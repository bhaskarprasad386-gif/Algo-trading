from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
import json

from app.backtesting import journal_daily as daily


class PublicationBatchTests(TestCase):
    today = date(2026, 12, 19)

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        daily.queue_backfill(self.root, start="2026-12-15", end="2026-12-18", today=self.today)
        self.refresh = self.enterContext(patch.object(daily, "refresh_drive_catalog"))
        self.verify = self.enterContext(patch.object(daily, "verify_drive_sessions"))
        self.verify.side_effect = lambda state, sessions, **kw: {
            sessions[0]: dict(publication="PUBLISHED", parquet=dict(sha256="a"*64))}

    def process(self, limit):
        return daily.run_daily(self.root, guard=lambda: True, today=self.today, max_sessions=limit)

    def test_recent_day_and_oldest_share_slots(self):
        report = self.process(2)
        self.assertEqual(report["attempted"], ["2026-12-18", "2026-12-15"])
        self.assertEqual(report["pending"], report["deferred"])
        self.assertEqual(self.verify.call_count, 2)
        self.assertIn("Batch limit", daily.format_summary(report))

    def test_failure_consumes_slot_and_rotates(self):
        self.verify.side_effect = daily.VerificationError("missing")
        first = self.process(1)
        self.assertEqual(len(first["review"]), 1)
        self.assertEqual(len(first["pending"]), 4)
        self.assertEqual(self.process(1)["attempted"], ["2026-12-16"])

    def test_interrupted_session_retained(self):
        self.verify.side_effect = daily.RefreshDeferred()
        with self.assertRaises(daily.RefreshDeferred):
            self.process(1)
        saved = json.loads((self.root/"daily-v1"/"pending.json").read_text())
        self.assertEqual(saved[-1], "2026-12-15")
        self.assertEqual(len(saved), 4)

    def test_invalid_limit_no_io(self):
        for limit in (True, 0, -1, 367):
            with self.assertRaises(ValueError):
                self.process(limit)
        self.refresh.assert_not_called()
        self.verify.assert_not_called()
