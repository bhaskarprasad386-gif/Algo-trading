"""Exact startup floors and offline-only migration of populated shards."""
import fcntl
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.market_data.persistence import DailySQLiteMarketDataRepository
from time import time_ns
from app.market_data import recorder_startup_watermarks as module
from app.market_data import prepare_recorder_receive_floor as maintenance


def _legacy(path, count=10000):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE callback_observation_identity ("
                   "source TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL, "
                   "timestamp_ns INTEGER NOT NULL, receive_identity_ns INTEGER NOT NULL, "
                   "PRIMARY KEY (source,instrument,timeframe,timestamp_ns,receive_identity_ns))")
        db.executemany("INSERT INTO callback_observation_identity VALUES ('s','i','tick',?,?)",
                       ((n, count - n) for n in range(count)))
        # A global maximum cannot use the newest source timestamp.
        db.execute("INSERT INTO callback_observation_identity VALUES ('other','j','event',0,99999999)")


class ReceiveFloorTests(TestCase):
    def test_legacy_scan_exact_no_schema_mutation(self):
        with TemporaryDirectory() as d:
            path = Path(d)/"journal_2027_01_01.sqlite3"
            _legacy(path)
            self.assertEqual(module.read_shard_watermarks(path,source="s",timeframe="tick"), (0,99999999))
            with sqlite3.connect(path) as db:
                self.assertFalse(module.has_receive_floor_index(db))

    def test_indexed_lookup_is_bounded_and_exact_with_committed_wal(self):
        with TemporaryDirectory() as d:
            path = Path(d)/"journal_2027_01_01.sqlite3"
            _legacy(path,100000)
            db = sqlite3.connect(path)
            try:
                db.execute("PRAGMA journal_mode=WAL")
                db.execute(module.RECEIVE_FLOOR_INDEX_SQL)
                db.commit()
                db.execute("INSERT INTO callback_observation_identity VALUES ('s','i','tick',42,999999999)")
                db.commit()
                # Keep the writer open, so the committed frame is visible via WAL.
                self.assertEqual(module.read_shard_watermarks(path,source="s",timeframe="tick"), (0,999999999))
                query=f"SELECT COALESCE(MAX(receive_identity_ns),0) FROM callback_observation_identity INDEXED BY {module.RECEIVE_FLOOR_INDEX}"
                steps=[]
                db.set_progress_handler(lambda: steps.append(1) or 0,1)
                self.assertEqual(db.execute(query).fetchone()[0],999999999)
                db.set_progress_handler(None,0)
                self.assertLess(len(steps),100)  # VM work, not noisy CI wall-clock
                db.execute("DELETE FROM callback_observation_identity WHERE receive_identity_ns=999999999")
                db.rollback()
                self.assertEqual(module.read_shard_watermarks(path,source="s",timeframe="tick"), (0,999999999))
                db.execute("DELETE FROM callback_observation_identity WHERE receive_identity_ns=999999999")
                db.commit()
                self.assertEqual(module.read_shard_watermarks(path,source="s",timeframe="tick"), (0,99999999))
            finally:
                db.close()

    def test_partial_named_index_is_not_trusted(self):
        with TemporaryDirectory() as d:
            path=Path(d)/"journal_2027_01_01.sqlite3"
            _legacy(path)
            with sqlite3.connect(path) as db:
                db.execute(f"CREATE INDEX {module.RECEIVE_FLOOR_INDEX} ON callback_observation_identity(receive_identity_ns) WHERE source='s'")
                self.assertFalse(module.has_receive_floor_index(db))
            self.assertEqual(module.read_shard_watermarks(path,source="s",timeframe="tick"),(0,99999999))

    def test_new_opted_in_shard_has_index_existing_populated_shard_does_not_build(self):
        with TemporaryDirectory() as d:
            old=Path(d)/"old.sqlite3"
            c=HistoricalCatalog(str(old))
            c._db.execute("INSERT INTO callback_observation_identity "
                          "(source,instrument,timeframe,timestamp_ns,receive_identity_ns,payload_hash,committed_at_ns) "
                          "VALUES ('s','i','tick',1,17,'h',1)")
            c._db.commit()
            c.close()
            c=HistoricalCatalog(str(old),new_callback_receive_floor_index=True)
            self.assertFalse(module.has_receive_floor_index(c._db))
            c.close()
            c=HistoricalCatalog(str(Path(d)/"new.sqlite3"),new_callback_receive_floor_index=True)
            self.assertTrue(module.has_receive_floor_index(c._db))
            c.close()

    def test_repository_writes_create_index_and_preserve_sequence_and_receive_floors(self):
        with TemporaryDirectory() as d:
            base=Path(d)/"journal.sqlite3"
            repo=DailySQLiteMarketDataRepository(str(base),synchronous="FULL",
                                               new_callback_receive_floor_index=True)
            try:
                record=HistoricalRecord(source="shared-index-runner",instrument="NSE:NSE:NIFTY",
                                        timeframe="tick",timestamp_ns=time_ns(),payload={"ltp":100.},
                                        sequence=77)
                self.assertTrue(repo.write_observation_if_identity_absent(record,receive_identity_ns=987654321))
                self.assertFalse(repo.write_observation_if_identity_absent(record,receive_identity_ns=987654321))
                shards=repo.catalog.shard_paths()
                self.assertEqual(len(shards),1)
                with sqlite3.connect(shards[0]) as db:
                    self.assertTrue(module.has_receive_floor_index(db))
                baseline,receive=repo.catalog.read_live_startup_watermarks(
                    source="shared-index-runner",timeframe="tick")
                self.assertEqual(list(baseline.values()),[77])
                self.assertEqual(receive,987654321)
            finally:
                repo.close()

    def test_offline_provisioning_respects_both_leases_and_is_idempotent(self):
        with TemporaryDirectory() as d:
            base=Path(d)/"journal.sqlite3"
            path=Path(d)/"journal_2027_01_01.sqlite3"
            _legacy(path)
            feed_lock=Path(d)/"feed.lock"
            spool_lock=Path(str(base)+".spool.owner.lock")
            feed_lock.touch()
            spool_lock.touch()
            for lock in (feed_lock,spool_lock):
                with lock.open("r+") as owner:
                    fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    with self.assertRaisesRegex(RuntimeError,"active owner"):
                        maintenance.provision_offline(base,feed_owner_lock=feed_lock)
                    self.assertEqual(maintenance.inventory(base)[0][1],"NEEDS_INDEX")
            with patch.object(maintenance.shutil,"disk_usage") as disk:
                disk.return_value.free=10**12
                self.assertEqual(maintenance.provision_offline(base,feed_owner_lock=feed_lock)[0][1],"CREATED")
                self.assertEqual(maintenance.provision_offline(base,feed_owner_lock=feed_lock)[0][1],"INDEXED")
            self.assertEqual(module.read_shard_watermarks(path,source="s",timeframe="tick"), (0,99999999))

    def test_offline_insufficient_space_rolls_back(self):
        with TemporaryDirectory() as d:
            base=Path(d)/"journal.sqlite3"
            path=Path(d)/"journal_2027_01_01.sqlite3"
            _legacy(path,20)
            feed=Path(d)/"feed.lock"
            feed.touch()
            Path(str(base)+".spool.owner.lock").touch()
            with patch.object(maintenance.shutil,"disk_usage") as disk:
                disk.return_value.free=0
                with self.assertRaisesRegex(RuntimeError,"insufficient"):
                    maintenance.provision_offline(base,feed_owner_lock=feed)
            self.assertEqual(maintenance.inventory(base)[0][1],"NEEDS_INDEX")
            self.assertEqual(module.read_shard_watermarks(path,source="s",timeframe="tick"),(0,99999999))
