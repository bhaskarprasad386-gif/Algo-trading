from contextlib import closing
import datetime as dt
import fcntl
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent/'offline_retention'))
import morning_retry_snapshot as job


class RescueTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name)
        self.source = self.base / job.TARGET
        self.worker = job.snapshot
        self.now = dt.datetime(2026,12,17,23,40,tzinfo=job.IST)
        self.lock = self.base / "worker.lock"
        self.lock.touch()
        self.other = self.base / job.TARGET.replace("_17.", "_16.")
        self.other.write_bytes(b"must never be opened for backup")
        with closing(sqlite3.connect(self.source)) as db:
            db.executescript("""CREATE TABLE data_catalog(source,timeframe,sequence,payload);
            INSERT INTO data_catalog VALUES('shared-index-runner','tick',1,zeroblob(1100000));
            INSERT INTO data_catalog VALUES('shared-index-runner','tick',2,zeroblob(50));""")
        with closing(sqlite3.connect(self.base/"evidence.sqlite3")) as db:
            db.execute("CREATE TABLE copies(name,stamp)")
            self.worker.create_physical_table(db)
        ctx = patch.multiple(self.worker, BASE=self.base, STATE=self.base,
                             PHYSICAL_REMOTE=str(self.base/"physical-v1"),
                             stream_command=lambda:["/usr/bin/rclone","--config","/dev/null"])
        ctx.start()
        self.addCleanup(ctx.stop)

    def run_once(self, sleep=lambda _:None):
        return job.rescue(self.worker, now=lambda:self.now, sleep=sleep,route=lambda:"127.0.0.1")

    def test_real_local_rclone_and_repeat(self):
        original = self.source.read_bytes()
        row = self.run_once()
        self.assertEqual(row[0],2)
        self.assertTrue(Path(row[1]).is_file())
        self.assertEqual(self.run_once(),row)
        self.assertEqual(self.source.read_bytes(),original)
        self.assertEqual(self.other.read_bytes(),b"must never be opened for backup")
        self.assertEqual(len(list(self.base.rglob("manifest.json"))),1)

    def test_busy_lock(self):
        with self.lock.open("rb") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            with self.assertRaises(BlockingIOError):
                self.run_once()

    def test_source_changed(self):
        def change(_):
            with self.source.open("ab") as dst:
                dst.write(b"late")
        with self.assertRaisesRegex(ValueError,"source changed"):
            self.run_once(change)

    def test_daytime_rejected(self):
        self.now = self.now.replace(hour=11)
        with self.assertRaisesRegex(RuntimeError,"DEFER"):
            self.run_once()

    def test_tiny_replacement_rejected(self):
        self.source.write_bytes(b"tiny")
        with self.assertRaisesRegex(RuntimeError,"SMALL"):
            self.run_once()

    def test_transfer_failure_does_not_create_receipt(self):
        with patch.object(self.worker,"stream_component",side_effect=BrokenPipeError):
            with self.assertRaises(BrokenPipeError):
                self.run_once()
        with closing(sqlite3.connect(self.base/"evidence.sqlite3")) as db:
            self.assertEqual(db.execute("select count(*) from physical_copies").fetchone(),(0,))

import morning_dec17_recovery as recovery


class PreopenTests(unittest.TestCase):
    def test_budget(self):
        self.assertEqual(recovery.budget(recovery.START.replace(hour=5,minute=45)),5400)
        self.assertLess(recovery.budget(recovery.LAST-dt.timedelta(seconds=1)),4500)
        for value in (recovery.START-dt.timedelta(seconds=1), recovery.LAST, recovery.END):
            with self.assertRaises(RuntimeError):
                recovery.budget(value)

    def test_quiet_source_and_wal(self):
        now = recovery.START
        old = int(now.timestamp()-601)*10**9
        new = int(now.timestamp()-2)*10**9
        stamp = {"":[1,2,8900000000,old,old],"-wal":[1,3,123,old,old]}
        recovery.check_source(stamp,now)
        for suffix in stamp:
            for field in (3,4):
                stamp[suffix][field]=new
                with self.assertRaisesRegex(RuntimeError,"NOT_QUIET"):
                    recovery.check_source(stamp,now)
                stamp[suffix][field]=old
        stamp[""][2]=4096
        with self.assertRaisesRegex(RuntimeError,"SMALLER"):
            recovery.check_source(stamp,now)

    def test_hashes(self):
        for path, digest in recovery.FILES.items():
            data = (Path(__file__).resolve().parents[1]/path).read_bytes()
            self.assertEqual(recovery.hashlib.sha256(data).hexdigest(),digest)


if __name__ == '__main__':
    unittest.main()
