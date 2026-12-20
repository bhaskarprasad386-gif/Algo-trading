from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from app.backtesting import journal_audit as audit
from app.backtesting import journal_daily as daily
from app.backtesting.journal_summary import format_summary


class StorageTests(TestCase):
    def test_real_db_and_wal_budget(self):
        total = 8891224064 + 11812072
        plan = audit.scratch_plan(total, 14 * 1024**3, export=True)
        self.assertEqual(plan["required_bytes"], 15229157734)
        self.assertGreater(plan["shortfall_bytes"], 0)
        exact = audit.scratch_plan(total, plan["required_bytes"], export=True)
        self.assertEqual(exact["shortfall_bytes"], 0)
        self.assertEqual(audit.scratch_plan(total, 0, export=False)["output_estimate_bytes"], 0)

    def test_no_download_when_only_restore_fits(self):
        snap = SimpleNamespace(components=[SimpleNamespace(uncompressed_bytes=n)
                                          for n in (8891224064, 11812072)])
        verify = Mock()
        with TemporaryDirectory() as state, patch.object(
                audit.shutil, "disk_usage", return_value=SimpleNamespace(free=14*1024**3)):
            with self.assertRaises(audit.ScratchSpaceError):
                audit.audit_snapshot(state, snap, lambda: True, 0, verify, export_hash="a"*64)
            verify.assert_not_called()
            self.assertFalse(list(Path(state).iterdir()))

    def test_skip_large_day_keep_queue(self):
        failure = audit.ScratchSpaceError(audit.scratch_plan(10**10, 10**9, export=True))
        item = dict(publication="PUBLISHED", parquet={"sha256":"b"*64})
        with TemporaryDirectory() as state, patch.object(daily, "refresh_drive_catalog"), patch.object(
                daily, "verify_drive_sessions", side_effect=[failure, {"2026-12-18":item}]):
            today = date(2026, 12, 20)
            daily.queue_backfill(state, start="2026-12-17", end="2026-12-18", today=today)
            result = daily.run_daily(state, guard=lambda: True, today=today)
            self.assertEqual(result["pending"], ["2026-12-17"])
            self.assertEqual(result["review"]["2026-12-17"], "LOW_DISK_SPACE")
            self.assertIn("Low disk", format_summary(result))

    def test_local_capacity_command(self):
        import io
        import json
        from app.historical_data import capacity
        row = {"snapshot_id":"a"*32, "declared_bytes":8903036136}
        with patch("sys.argv", ["capacity", "--state", ".", "--session", "2026-12-17"]), \
                patch.object(capacity, "plan_drive_verification", return_value={"2026-12-17":row}), \
                patch.object(capacity.shutil, "disk_usage", return_value=SimpleNamespace(free=14*1024**3)), \
                patch("sys.stdout", new_callable=io.StringIO) as out:
            self.assertEqual(capacity.main(), 75)
            self.assertEqual(json.loads(out.getvalue())["shortfall_bytes"], 15229157734-14*1024**3)
