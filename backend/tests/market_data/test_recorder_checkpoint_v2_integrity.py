"""V2 proof regressions using actual SQLite transactions, WAL, and ledger files."""
from datetime import date
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.recorder_committed_checkpoint import (
    CHECKPOINT_SCHEMA_VERSION,
    read_checkpoint_witness,
    read_committed_checkpoint_record,
)
from app.market_data import recorder_startup_watermarks as wm

SOURCE = "shared-index-runner"
TIMEFRAME = "tick"
TODAY = date(2027, 1, 1)
HISTORICAL = date(2026, 12, 31)


class RecorderCheckpointIntegrityTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.base = self.root / "journal.sqlite3"
        self.coord = SQLiteArrivalSequenceCoordinator(self.base)
        self.addCleanup(self.coord.close)
        self.coord.ensure_at_least(source=SOURCE, timeframe=TIMEFRAME, minimum=1000)

    def path(self, day=TODAY):
        return self.root / f"journal_{day:%Y_%m_%d}.sqlite3"

    def writer(self, path=None):
        cat = HistoricalCatalog(str(path or self.path()), wal_autocheckpoint=0)
        cat.set_checkpoint_stream_identity(self.coord.stream_identity)
        self.addCleanup(cat.close)
        return cat

    def record(self, sequence, *, source=SOURCE):
        return HistoricalRecord(source=source, instrument="NSE:NSE:NIFTY", timeframe=TIMEFRAME,
                                timestamp_ns=sequence + 100, sequence=sequence, payload={"ltp": 100.0})

    def report(self, path=None):
        return wm.read_incremental_shard_watermarks(
            [path or self.path()], source=SOURCE, timeframe=TIMEFRAME,
            coordinator=self.coord, today_date=TODAY,
        )

    def insert(self, cat, seq=20, recv=200):
        self.assertTrue(cat.ingest_observation_if_identity_absent(
            self.record(seq), receive_identity_ns=recv,
        ))

    def assert_floors(self, report, sequence, receive, *, path=None, status="VERIFIED_INCREMENTAL"):
        self.assertEqual(report["baseline"][(path or self.path()).resolve()], sequence)
        self.assertEqual(report["receive_maximum"], receive)
        self.assertEqual(report["checkpoint_status"], status)

    def assert_checkpoint(self, cat, seq, recv):
        cp = read_committed_checkpoint_record(cat._db, source=SOURCE, timeframe=TIMEFRAME)
        self.assertEqual((cp.committed_sequence, cp.receive_identity_ns), (seq, recv))
        self.assertEqual(cp.schema_version, CHECKPOINT_SCHEMA_VERSION)
        self.assertEqual(read_checkpoint_witness(cat._db, source=SOURCE, timeframe=TIMEFRAME), (seq, recv))

    def test_all_public_write_paths_and_duplicate_identities(self):
        cat = self.writer()
        self.insert(cat, 10, 100)
        self.assert_checkpoint(cat, 10, 100)
        self.assertEqual(cat.ingest_observations_if_identity_absent_batch(
            ((self.record(20), 200, None, None, 200),)), (True,))
        self.assert_checkpoint(cat, 20, 200)
        self.assertEqual(cat.ingest_observations_if_identity_absent_batch(
            ((self.record(20), 200, None, None, 200),)), (False,))
        self.assertFalse(cat.ingest_observation_if_identity_absent(self.record(20), receive_identity_ns=200))
        self.assert_checkpoint(cat, 20, 200)
        self.assertEqual(cat.ingest(self.record(30)), 1)
        self.assert_checkpoint(cat, 30, 200)
        self.assertEqual(cat.ingest_if_absent(self.record(40)), 1)
        self.assert_checkpoint(cat, 40, 200)
        self.assertEqual(cat.ingest_if_absent_batch((self.record(50), self.record(60))), 2)
        self.assert_checkpoint(cat, 60, 200)
        self.assertEqual(cat.ingest_events((self.record(70),)), 1)
        self.assertEqual(cat.append((self.record(80),)), 1)
        self.assert_checkpoint(cat, 80, 200)
        with patch.object(wm, "_read_exact_shard_floors", side_effect=AssertionError("historical scan")):
            self.assert_floors(self.report(), 80, 200)

    def test_sparse_nonmonotone_batches_keep_exact_maxima(self):
        cat = self.writer()
        self.insert(cat, 20, 200)
        self.insert(cat, 10, 100)
        self.assert_checkpoint(cat, 20, 200)

    def test_global_receive_floor_includes_other_stream(self):
        cat = self.writer()
        self.insert(cat, 20, 200)
        self.assertTrue(cat.ingest_observation_if_identity_absent(
            self.record(30, source="other"), receive_identity_ns=400))
        self.assert_checkpoint(cat, 20, 400)
        self.assert_floors(self.report(), 20, 400)

    def test_behind_checkpoint_with_same_stream_identity(self):
        cat = self.writer()
        self.insert(cat)
        cat._db.execute("UPDATE recorder_committed_checkpoints SET committed_sequence=10")
        cat._db.commit()
        self.assert_floors(self.report(), 20, 200, status="DEGRADED_FALLBACK")

    def test_ahead_checkpoint_within_reservation(self):
        cat = self.writer()
        self.insert(cat)
        cat._db.execute("UPDATE recorder_committed_checkpoints SET committed_sequence=21")
        cat._db.commit()
        self.assert_floors(self.report(), 20, 200, status="DEGRADED_FALLBACK")

    def test_receive_floor_corruption_detected_both_directions(self):
        cat = self.writer()
        self.insert(cat)
        for bad in (100, 300):
            with self.subTest(bad=bad):
                cat._db.execute("UPDATE recorder_committed_checkpoints SET receive_identity_ns=?", (bad,))
                cat._db.commit()
                self.assert_floors(self.report(), 20, 200, status="DEGRADED_FALLBACK")

    def test_wal_old_writer_advances_witness_but_not_checkpoint(self):
        cat = self.writer()
        self.insert(cat)
        # Model prior/foreign SQL writer bypassing the Python checkpoint helper.
        cat._db.execute("INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?,?)",
                        (*self.record(30).identity(), "{}", "hash", 0))
        cat._db.execute("INSERT INTO callback_observation_identity VALUES(?,?,?,?,?,?,?,?,?)",
                        (SOURCE, "NSE:NSE:NIFTY", TIMEFRAME, 130, 300, None, None, "hash", 0))
        cat._db.commit()
        self.assertGreater(Path(str(self.path()) + "-wal").stat().st_size, 0)
        self.assertEqual(read_checkpoint_witness(cat._db, source=SOURCE, timeframe=TIMEFRAME), (30, 300))
        self.assert_floors(self.report(), 30, 300, status="DEGRADED_FALLBACK")

    def test_wal_valid_checkpoint_fast_path_without_scan(self):
        cat = self.writer()
        self.insert(cat)
        self.assertGreater(Path(str(self.path()) + "-wal").stat().st_size, 0)
        with patch.object(wm, "_read_exact_shard_floors", side_effect=AssertionError("scan")):
            self.assert_floors(self.report(), 20, 200)

    def test_rollback_includes_checkpoint_and_witness(self):
        cat = self.writer()
        self.insert(cat)
        cat._db.execute("""CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON recorder_committed_checkpoints
                            BEGIN SELECT RAISE(ABORT,'test crash'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.insert(cat, 30, 300)
        self.assert_checkpoint(cat, 20, 200)
        self.assertEqual(cat._db.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0], 1)
        self.assertEqual(cat._db.execute("SELECT COUNT(*) FROM callback_observation_identity").fetchone()[0], 1)

    def test_destructive_mutations_invalidate_witness(self):
        cat = self.writer()
        self.insert(cat)
        cat._db.execute("DELETE FROM data_catalog")
        cat._db.commit()
        self.assertIsNone(read_checkpoint_witness(cat._db, source=SOURCE, timeframe=TIMEFRAME))
        self.assert_floors(self.report(), 0, 200, status="DEGRADED_FALLBACK")

    def test_trigger_missing_forces_exact_fallback(self):
        cat = self.writer()
        self.insert(cat)
        cat._db.execute("DROP TRIGGER recorder_witness_event_insert")
        cat._db.commit()
        self.assert_floors(self.report(), 20, 200, status="DEGRADED_FALLBACK")

    def test_historical_wal_invalidates_cached_verification(self):
        path = self.path(HISTORICAL)
        cat = self.writer(path)
        self.insert(cat)
        cat.close()
        self.assert_floors(self.report(path), 20, 200, path=path)
        skipped = self.report(path)
        self.assertEqual(skipped["skipped_historical_shards"], (path.name,))
        writer = self.writer(path)
        self.insert(writer, 30, 300)
        self.assertGreater(Path(str(path) + "-wal").stat().st_size, 0)
        report = self.report(path)
        self.assert_floors(report, 30, 300, path=path)
        self.assertEqual(report["skipped_historical_shards"], ())
        self.assertIsNone(self.coord.get_verified_shard_checkpoint(
            shard_name=path.name, source=SOURCE, timeframe=TIMEFRAME,
        ))

    def test_historical_wal_with_stale_checkpoint_after_cache(self):
        path = self.path(HISTORICAL)
        cat = self.writer(path)
        self.insert(cat)
        cat.close()
        self.report(path)
        self.assertEqual(self.report(path)["skipped_historical_shards"], (path.name,))
        writer = self.writer(path)
        writer._db.execute("INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?,?)",
                           (*self.record(30).identity(), "{}", "hash", 0))
        writer._db.commit()
        result = self.report(path)
        self.assertEqual(result["skipped_historical_shards"], ())
        self.assert_floors(result, 30, 200, path=path, status="DEGRADED_FALLBACK")

    def test_stat_cache_rechecks_ctime_when_mtime_restored(self):
        path = self.path(HISTORICAL)
        cat = self.writer(path)
        self.insert(cat)
        cat.close()
        self.report(path)
        old_stat = path.stat()
        self.assertEqual(self.report(path)["skipped_historical_shards"], (path.name,))
        with sqlite3.connect(path) as db:
            db.execute("UPDATE recorder_committed_checkpoints SET committed_sequence=10")
        # Close the connection before restoring mtime: SQLite's context manager
        # commits but does not close the handle.
        db.close()
        os.utime(path, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
        result = self.report(path)
        self.assertEqual(result["skipped_historical_shards"], ())
        self.assert_floors(result, 20, 200, path=path, status="DEGRADED_FALLBACK")

    def test_offline_migration_v1_exact_repair_and_repeat_no_scan(self):
        path = self.path()
        cat = self.writer(path)
        self.insert(cat)
        cat._db.execute("UPDATE recorder_committed_checkpoints SET schema_version=1, committed_sequence=999")
        cat._db.commit()
        cat.close()
        result = wm.migrate_shard_checkpoint_offline(
            path, source=SOURCE, timeframe=TIMEFRAME, stream_identity=self.coord.stream_identity,
            provision_indexes=False,
        )
        self.assertTrue(result["migrated"])
        self.assertEqual(result["committed_sequence"], 20)
        self.assertEqual(self.coord.latest_reserved_sequence(source=SOURCE, timeframe=TIMEFRAME), 1000)
        with patch.object(wm, "_read_exact_shard_floors", side_effect=AssertionError("repeat scan")):
            result2 = wm.migrate_shard_checkpoint_offline(
                path, source=SOURCE, timeframe=TIMEFRAME, stream_identity=self.coord.stream_identity,
                provision_indexes=False,
            )
            self.assertFalse(result2["migrated"])
            self.assertEqual(result2["status"], "ALREADY_VERIFIED")
            self.assert_floors(self.report(), 20, 200)

    def test_migration_of_populated_v1_shard_without_witness(self):
        path = self.path()
        cat = self.writer(path)
        self.insert(cat)
        for (name,) in cat._db.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'recorder_witness_%'").fetchall():
            cat._db.execute(f"DROP TRIGGER {name}")
        cat._db.execute("DROP TABLE recorder_checkpoint_witness_state")
        cat._db.execute("DROP TABLE recorder_checkpoint_witness_sequences")
        cat._db.execute("UPDATE recorder_committed_checkpoints SET schema_version=1")
        cat._db.commit()
        cat.close()
        self.assert_floors(self.report(), 20, 200, status="DEGRADED_FALLBACK")
        result = wm.migrate_shard_checkpoint_offline(
            path, source=SOURCE, timeframe=TIMEFRAME, stream_identity=self.coord.stream_identity,
            provision_indexes=False,
        )
        self.assertTrue(result["migrated"])
        reopened = self.writer(path)
        self.insert(reopened, 30, 300)
        with patch.object(wm, "_read_exact_shard_floors", side_effect=AssertionError("scan")):
            self.assert_floors(self.report(), 30, 300)

    def test_valid_old_shard_validation_does_not_open_sqlite_file(self):
        path = self.path(HISTORICAL)
        cat = self.writer(path)
        self.insert(cat)
        cat.close()
        self.assert_floors(self.report(path), 20, 200, path=path)
        real_connect = sqlite3.connect
        def guarded_connect(database, *args, **kwargs):
            self.assertNotIn(path.name, str(database))
            return real_connect(database, *args, **kwargs)
        with patch.object(wm.sqlite3, "connect", side_effect=guarded_connect):
            result = self.report(path)
        self.assertEqual(result["skipped_historical_shards"], (path.name,))

    def test_wrong_stream_binding_cannot_be_silently_overwritten(self):
        cat = self.writer()
        self.insert(cat)
        cat._db.execute("UPDATE recorder_committed_checkpoints SET stream_identity='other-stream'")
        cat._db.commit()
        self.insert(cat, 30, 300)
        cp = read_committed_checkpoint_record(cat._db, source=SOURCE, timeframe=TIMEFRAME)
        self.assertEqual(cp.stream_identity, "other-stream")
        self.assert_floors(self.report(), 30, 300, status="DEGRADED_FALLBACK")


if __name__ == "__main__":
    unittest.main()
