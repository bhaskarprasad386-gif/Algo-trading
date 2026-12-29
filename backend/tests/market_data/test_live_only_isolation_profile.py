"""Production profile tests: no second spool, no auto replay, no bypass."""
from pathlib import Path
from datetime import datetime, date
from zoneinfo import ZoneInfo
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from app.core.config import Settings
from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.market_data.daily_shard_catalog import _record_date
from app.market_data.shared_index_ingress_guard import require_no_unreconciled_secondary_spool


class LiveOnlyIsolationProfileTests(unittest.TestCase):
    def settings(self, **kwargs):
        return Settings(_env_file=None, SHARED_INDEX_LIVE_ONLY_ISOLATION_PROFILE=True,
                        **({"SHARED_INDEX_OWNER_LOCK": "/tmp/test-owner.lock"} | kwargs))

    def test_profile_selects_existing_isolated_receipt_path(self):
        s = self.settings()
        self.assertTrue(s.SHARED_INDEX_RECORDER_PROCESS_ENABLED)
        self.assertTrue(s.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED)
        self.assertTrue(s.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED)
        self.assertFalse(s.SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED)
        self.assertFalse(s.SHARED_INDEX_SEGMENTED_SPOOL_ENABLED)
        self.assertFalse(s.BACKTESTING_ENABLED)
        self.assertFalse(s.BACKTEST_CONTRACT_MASTER_AUTO_SYNC)
        self.assertEqual(s.SHARED_INDEX_EXPORT_SNAPSHOT_PATH, "")

    def test_incompatible_profiles_are_rejected(self):
        for conflict in (
            {"SHARED_INDEX_OWNER_LOCK": ""},
            {"SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED": False},
            {"SHARED_INDEX_EXPORT_SNAPSHOT_PATH": "/tmp/replay.json"},
            {"BACKTESTING_ENABLED": True},
            {"BACKTEST_CONTRACT_MASTER_AUTO_SYNC": True},
            {"SHARED_INDEX_SEGMENTED_SPOOL_ENABLED": True},
            {"SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED": True},
        ):
            with self.subTest(conflict=conflict), self.assertRaises(ValueError):
                self.settings(**conflict)

    def test_profile_is_opt_in_for_non_systemd_clients(self):
        s = Settings(_env_file=None)
        self.assertFalse(s.SHARED_INDEX_LIVE_ONLY_ISOLATION_PROFILE)
        self.assertFalse(s.SHARED_INDEX_RECORDER_PROCESS_ENABLED)

    def test_pending_secondary_spool_is_preserved_and_fenced(self):
        with TemporaryDirectory() as tmp:
            journal = Path(tmp)/"journal.sqlite3"
            forbidden = Path(f"{journal}.ingress_overflow")
            require_no_unreconciled_secondary_spool(journal)
            forbidden.touch()
            require_no_unreconciled_secondary_spool(journal)
            forbidden.write_bytes(b"unreconciled evidence")
            with self.assertRaises(RuntimeError):
                require_no_unreconciled_secondary_spool(journal)
            self.assertEqual(forbidden.read_bytes(), b"unreconciled evidence")

    def test_catalog_batches_obey_connection_variable_limit_and_deduplicate(self):
        for limit in (999, 32766):
            with self.subTest(limit=limit):
                catalog = HistoricalCatalog(synchronous="FULL")
                try:
                    catalog._db.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)
                    rows = tuple(
                        (HistoricalRecord("angelone-live", "NFO:NFO:1", "event",
                                          1700000000000000000 + i, {"ltp": i}, i + 1),
                         i + 1, None, None, 1700000000000000000 + i)
                        for i in range(520)
                    )
                    self.assertEqual(catalog.ingest_observations_if_identity_absent_batch(rows),
                                     (True,) * 520)
                    self.assertEqual(catalog.ingest_observations_if_identity_absent_batch(rows),
                                     (False,) * 520)
                    count = catalog._db.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0]
                    self.assertEqual(count, 520)
                finally:
                    catalog.close()

    def test_cached_shard_dates_keep_exact_midnight_and_out_of_order(self):
        midnight = int(datetime(2026, 12, 29, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()) * 1_000_000_000
        self.assertEqual(_record_date(midnight - 1), date(2026, 12, 28))
        self.assertEqual(_record_date(midnight), date(2026, 12, 29))
        self.assertEqual(_record_date(midnight - 1), date(2026, 12, 28))
        self.assertEqual(_record_date(midnight + 86_400_000_000_000), date(2026, 12, 30))

    def test_even_dangling_symlink_is_fenced(self):
        with TemporaryDirectory() as tmp:
            journal = Path(tmp)/"journal.sqlite3"
            forbidden = Path(f"{journal}.ingress_overflow")
            forbidden.symlink_to(Path(tmp)/"nonexistent")
            with self.assertRaises(RuntimeError):
                require_no_unreconciled_secondary_spool(journal)
            self.assertTrue(forbidden.is_symlink())


if __name__ == "__main__":
    unittest.main()
