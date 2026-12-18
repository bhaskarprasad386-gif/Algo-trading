"""Exercise production hub registration and the closed-shard archive handoff."""
from contextlib import closing
import datetime as dt
import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
from threading import current_thread
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
MARKET = ROOT / "backend/app/market_data"


def load(path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


owner = load(MARKET / "journal_retention.py")
# The hub's record converter is not involved in registration or retention.
with patch.dict(sys.modules, {"app.backtesting.market_data_replay": NS(MarketDataReplay=None)}):
    hub_module = load(MARKET / "shared_index_consumer_hub.py")
helper = load(Path(__file__).with_name("prepare.py"))
import morning_physical_evidence as physical


class HubTests(unittest.TestCase):
    def test_actual_registration_and_unregistration(self):
        hub = hub_module.SharedIndexConsumerHub()
        registry = owner.ConsumerRegistry()
        journal = NS(load_consumer_checkpoint=lambda name: 10, _retention_bind_hub=registry.bind)
        for name in ("nifty", "banknifty"):
            hub.register_durable(name, lambda record: None, journal)
        proof = {"high": 10, "consumers": ["banknifty", "nifty"]}
        hub._running = True
        for c in hub._consumers.values():
            c.thread = current_thread()
        with registry.guard(journal, proof):
            self.assertIs(registry.hub, hub)
        hub._consumers["banknifty"].thread = None
        self.assertTrue(hub.unregister("banknifty"))
        with self.assertRaises(RuntimeError):
            with registry.guard(journal, proof):
                self.fail("missing scanner accepted")


class MorningPreparation(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.path = root / "shared_index_observations_2025_01_01.sqlite3"
        newer = root / "shared_index_observations_2025_01_02.sqlite3"
        for path in (self.path, newer):
            with closing(sqlite3.connect(path)) as db:
                db.execute("create table data_catalog(source,timeframe,sequence)")
                db.execute("insert into data_catalog values('shared-index-runner','tick',1)")
                db.commit()
        with closing(sqlite3.connect(root / "shared_index_observations_arrival_sequence.sqlite3")) as db:
            db.executescript("""
                create table arrival_stream_identity(singleton,stream_id);
                create table arrival_sequence(source,timeframe,last_sequence);
                insert into arrival_sequence values('shared-index-runner','tick',5);
            """)
            db.execute("insert into arrival_stream_identity values(1,?)", ("a"*32,))
            db.commit()
        with closing(sqlite3.connect(root / "shared_index_observations.sqlite3.consumer-checkpoints.sqlite3")) as db:
            db.executescript("""
                create table shared_index_consumer_checkpoints(consumer_name,sequence);
                insert into shared_index_consumer_checkpoints values('a',2),('b',3);
            """)
        (root / "evidence.sqlite3").touch()
        class Clock(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2026,12,17,7,0,tzinfo=tz)
        for context in (patch.multiple(helper.r, BASE=root, STATE=root),
                        patch.object(helper.dt, "datetime", Clock),
                        patch.object(helper.r, "closed_identity", helper.r.file_id),
                        patch.object(helper.shutil, "disk_usage", return_value=NS(free=2**30))):
            context.start()
            self.addCleanup(context.stop)

    def test_reuse_exact_main_receipt(self):
        sha = hashlib.sha256(self.path.read_bytes()).hexdigest()
        evidence = {"ok": True, "stamp": physical.physical_identity(self.path),
                    "verified": {"main": {"sha256": sha}}, "manifest": "verified-manifest"}
        with patch.object(physical, "verify_physical_evidence", return_value=evidence), \
             patch.object(helper.r, "verify_remote") as upload:
            proof = json.loads(json.dumps(helper.prepare(self.path.name, True)))
            upload.assert_not_called()
        self.assertEqual(proof["key"], "verified-manifest")
        self.assertEqual(proof["consumers"], ["a","b"])
        self.assertEqual(proof["sha256"], sha)
        self.assertTrue(self.path.exists())

    def test_changed_stamp_requires_new_verified_copy(self):
        with patch.object(physical, "verify_physical_evidence",
                          return_value={"ok": False, "reason":"NO_EXACT_PHYSICAL_RECEIPT"}), \
             patch.object(helper.r, "verify_remote") as upload:
            proof = helper.prepare(self.path.name, True)
            upload.assert_called_once()
        self.assertTrue(proof["key"].endswith(".gz"))

    def test_failed_archive_readback_never_falls_through(self):
        with patch.object(physical, "verify_physical_evidence",
                          return_value={"ok": False, "reason":"REMOTE_COMPONENT_READBACK_FAILED:main"}), \
             patch.object(helper.r, "verify_remote") as upload:
            with self.assertRaisesRegex(RuntimeError, "physical archive verification failed"):
                helper.prepare(self.path.name, True)
            upload.assert_not_called()
        self.assertTrue(self.path.exists())

    def test_daily_handoff_and_cloud_failure(self):
        root=self.path.parent
        today=root/"shared_index_observations_2026_12_17.sqlite3"
        (root/"shared_index_observations_2025_01_02.sqlite3").rename(today)
        with self.assertRaisesRegex(RuntimeError,"not ahead"):
            helper.prepare(self.path.name,True,True)
        with closing(sqlite3.connect(today)) as db:
            db.execute("update data_catalog set sequence=5")
            db.commit()
        with self.assertRaisesRegex(RuntimeError,"unexpected consumers"):
            helper.prepare(self.path.name,True,True)
        with closing(sqlite3.connect(root/"shared_index_observations.sqlite3.consumer-checkpoints.sqlite3")) as db:
            db.execute("update shared_index_consumer_checkpoints set consumer_name=case consumer_name when 'a' then 'iv-skew-flip-banknifty_monthly' else 'iv-skew-flip-nifty_weekly' end")
            db.commit()
        with patch.dict(helper.os.environ,{}), patch.object(physical,"verify_physical_evidence",
                return_value={"ok":False,"reason":"NO_EXACT_PHYSICAL_RECEIPT"}), patch.object(helper.r,"verify_remote") as upload:
            upload.side_effect=OSError("offline")
            with self.assertRaises(OSError):
                helper.prepare(self.path.name,True,True)
            upload.side_effect=None
            proof=helper.prepare(self.path.name,True,True)
            self.assertEqual(proof["today"],owner.identity_main(today))
            self.assertTrue(proof["verified"])
            self.assertTrue(self.path.exists())
