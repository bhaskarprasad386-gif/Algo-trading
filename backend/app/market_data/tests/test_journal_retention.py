import datetime as dt
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data import journal_retention as job

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "deploy/offline_retention"))
import prepare
sys.path.pop(0)


class RetentionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        base = self.base = Path(directory.name)
        for module in (job, prepare.r):
            for key, value in (("BASE",base),("STATE",base),("window",lambda:None)):
                p = patch.object(module,key,value)
                p.start()
                self.addCleanup(p.stop)
        self.j = SharedIndexObservationJournal(str(base / "shared_index_observations.sqlite3"))
        self.addCleanup(self.j.close)
        self.catalog = self.j.repository.catalog
        self.repo = self.j._serialized_repository
        for day in (1,2):
            self.write(day,day)
        self.old,self.new = self.catalog.shard_paths()
        self.j._sequence_coordinator.ensure_at_least(source=self.j.SOURCE,timeframe='tick',minimum=2)
        for consumer in ('a','b'):
            self.j.save_consumer_checkpoint(consumer,2)
        self.assertEqual(self.catalog.count(),2)

    def write(self, day, seq):
        ts = int(dt.datetime(2025,1,day,10,tzinfo=job.IST).timestamp())*10**9
        self.repo.write_batch([HistoricalRecord("shared-index-runner","NIFTY","tick",ts,{"v":seq},seq)])

    def local(self,path):
        self.assertFalse(self.repo._lock.locked())
        self.assertNotIn(path,self.catalog._catalogs)
        return json.loads(json.dumps(prepare.prepare(path.name)))

    def run_job(self,mode='retire',hook=None):
        popen = subprocess.Popen
        def local_cmd(cmd,**kw):
            return popen(['rclone','--config','/dev/null']+cmd[-2:],**kw)
        with patch.object(job,'prepare',hook or self.local), patch.object(prepare.r,'REMOTE',str(self.base/'cloud')), patch.object(subprocess,'Popen',local_cmd):
            job.run(self.j,mode)

    def test_legacy_retention_environment_does_not_start_scheduler(self):
        for mode in ("audit", "retire"):
            with tempfile.TemporaryDirectory() as other, patch.dict(os.environ, {"ALGO_JOURNAL_RETENTION":mode}), patch.object(job, "start") as schedule:
                journal = SharedIndexObservationJournal(str(Path(other)/"shared_index_observations.sqlite3"))
                try:
                    schedule.assert_not_called()
                    self.assertEqual(journal.snapshot()["retention_policy"],
                                     {"scheduled":False,"mode":"MANUAL_ONLY","legacy_request_ignored":True})
                finally:
                    journal.close()

    def test_legacy_scheduler_entry_point_never_runs_handoff(self):
        with patch.object(job,"run") as run:
            self.assertFalse(job.start(self.j,"audit"))
            self.assertFalse(job.start(self.j,"retire"))
            run.assert_not_called()

    def test_audit(self):
        self.run_job('audit')
        self.assertEqual(self.catalog.count(),2)

    def test_retire(self):
        self.run_job()
        self.assertEqual(self.catalog.shard_paths(),(self.new,))
        self.assertEqual(self.catalog.count(),1)
        self.write(2,3)
        self.assertEqual(self.catalog.count(),2)

    def test_late(self):
        def late(p):
            proof=self.local(p)
            self.write(1,3)
            return proof
        with self.assertRaisesRegex(RuntimeError,'reopened'):
            self.run_job(hook=late)
        self.assertEqual(self.catalog.count(),3)

    def test_busy(self):
        with self.repo._lock, self.assertRaisesRegex(RuntimeError,'busy journal'):
            self.run_job()
        self.assertEqual(self.catalog.count(),2)

    def test_shutdown(self):
        self.j._retention_stop.set()
        with self.assertRaisesRegex(RuntimeError,'protected'):
            self.run_job()
        self.assertTrue(self.old.exists())

    def test_latest(self):
        with self.assertRaises(RuntimeError):
            self.catalog.release_previous_shard(self.new)

    def test_unverified(self):
        with self.assertRaises(OSError):
            self.run_job(hook=lambda p: (_ for _ in ()).throw(OSError()))
        self.assertEqual(self.catalog.count(),2)

    def test_low_space(self):
        from types import SimpleNamespace
        with patch.object(prepare.shutil,'disk_usage',return_value=SimpleNamespace(free=10)):
            with self.assertRaisesRegex(RuntimeError,'insufficient scratch'):
                self.run_job()
        self.assertTrue(self.old.exists())

    def test_protected(self):
        self.j._external_replay_enabled=True
        with self.assertRaisesRegex(RuntimeError,'protected'):
            self.run_job()
        self.assertTrue(self.old.exists())

    def test_cache_refill(self):
        keys=dict(source=self.j.SOURCE,timeframe='tick')
        self.catalog.instruments(**keys)
        self.catalog._instrument_shards(**keys)
        self.run_job()
        self.assertFalse(self.catalog._instrument_shard_cache)
        self.assertFalse(self.catalog._instrument_cache)
        self.assertEqual(self.catalog.instruments(**keys),('NIFTY',))

    def test_busy_shutdown_after_transfer(self):
        def shutdown(p):
            proof=self.local(p)
            self.j._retention_stop.set()
            return proof
        with self.assertRaisesRegex(RuntimeError,'protected'):
            self.run_job(hook=shutdown)
        self.assertTrue(self.old.exists())

    def test_interrupted(self):
        with patch.object(Path,'unlink',autospec=True) as unlink:
            # Inject a failure just at the source unlink boundary.
            unlink.side_effect=OSError("power loss")
            def simulated_upload(p):
                return dict(identity=job.identity(p),name=p.name,rows=1,high=1,
                            stream=self.j._sequence_coordinator.stream_identity,
                            consumers=['a','b'],key='simulated',verified=True)
            with self.assertRaisesRegex(OSError,'power loss'):
                self.run_job(hook=simulated_upload)
        with self.assertRaisesRegex(RuntimeError,'interrupted'):
            self.run_job()
        self.assertTrue(self.old.exists())

    def test_default_relative_path(self):
        self.j.close()
        previous = Path.cwd()
        self.addCleanup(os.chdir, previous)
        os.chdir(self.base)
        self.j = SharedIndexObservationJournal('./shared_index_observations.sqlite3')
        self.addCleanup(self.j.close)
        self.catalog = self.j.repository.catalog
        self.repo = self.j._serialized_repository
        self.old, self.new = self.catalog.shard_paths()
        self.assertFalse(self.old.is_absolute())
        self.assertIn(self.old, self.catalog._catalogs)
        self.run_job()
        self.assertEqual(self.catalog.shard_paths(), (self.new,))
        self.assertEqual(self.catalog.count(), 1)

    def test_foreign_directory(self):
        with patch.object(job, 'BASE', self.base / 'other'):
            with self.assertRaisesRegex(RuntimeError, 'unexpected path'):
                self.run_job()
        self.assertTrue(self.old.exists())
