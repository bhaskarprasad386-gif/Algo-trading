from datetime import date, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from app.backtesting import journal_daily as daily


class QueueRecoveryTest(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.jobs = self.root / "daily-v1"
        self.marker = self.jobs / "queued-through.json"

    def blocked(self, today):
        with self.assertRaises(daily.RefreshDeferred):
            daily.run_daily(self.root, today=today, guard=lambda: False)

    def test_outage_across_weekend(self):
        self.blocked(date(2026, 12, 17))
        with patch.object(daily, "refresh_drive_catalog"), patch.object(
                daily, "verify_drive_sessions", side_effect=daily.VerificationError("offline")):
            result = daily.run_daily(self.root, today=date(2026, 12, 22),
                                     guard=lambda: True, max_sessions=2)
        self.assertEqual(result["recovered"], ["2026-12-17", "2026-12-18"])
        self.assertEqual(result["attempted"], ["2026-12-21", "2026-12-16"])
        self.assertIn("Missed dates", daily.format_summary(result))
        self.blocked(date(2026, 12, 22))
        self.assertEqual(len(json.loads((self.jobs/"pending.json").read_text())), 4)

    def test_checkpoint_failure_cannot_advance_cursor(self):
        self.blocked(date(2026, 12, 17))
        with patch.object(daily, "_checkpoint", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.blocked(date(2026, 12, 19))
        self.assertEqual(json.loads(self.marker.read_text()), "2026-12-16")

    def test_reject_clock_rollback_and_missing_queue(self):
        self.blocked(date(2026, 12, 19))
        with self.assertRaises(ValueError):
            self.blocked(date(2026, 12, 18))
        (self.jobs/"pending.json").unlink()
        with self.assertRaisesRegex(ValueError, "queue missing"):
            self.blocked(date(2026, 12, 20))

    def test_long_outage_advances_in_chunks(self):
        start = date(2025, 1, 6)
        daily._queue_elapsed(self.root, {}, start)
        pending = {}
        target = start + timedelta(days=400)
        first = daily._queue_elapsed(self.root, pending, target)
        self.assertEqual(first["calendar_days_remaining"], 34)
        second = daily._queue_elapsed(self.root, pending, target)
        self.assertEqual(second["queued_through"], target.isoformat())
        self.assertEqual(second["calendar_days_remaining"], 0)
