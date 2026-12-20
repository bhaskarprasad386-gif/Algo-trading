import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from app.backtesting import journal_readiness as api
from app.backtesting import journal_summary as summary
from app.backtesting.drive_parquet import _remote, BLOCK
from app.backtesting.journal_daily import summarize_daily


class ReadinessTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.day = "2026-12-18"
        self.rows = {self.day: [self.row()]}
        self.report = dict(target=self.day, calendar="REGULAR", completed={},
                           pending=[self.day], review={self.day:"private error detail"})

    @staticmethod
    def row(count=100, key="a"):
        return dict(snapshot_id=key*32, manifest_sha256=key*64,
                    declared_records=count, metadata_status="METADATA_VALID")

    def check(self, days=1, pins=None):
        def lookup(state, sessions):
            return dict(generation=2, sessions={d:self.rows.get(d, []) for d in sessions})
        with patch.object(api, "lookup_drive_sessions", side_effect=lookup) as read:
            result = api.journal_readiness(self.root, end=self.day, days=days, pins=pins)
            read.assert_called_once()
            return result

    def receipt(self, key="a", version="c"):
        r = dict(session=self.day, sha256=version*64, manifest_sha256=key*64, records=100,
                 bytes=200, readback_verified=True, block_size=BLOCK, blocks=["e"*64])
        r["remote"] = _remote(r)
        folder = self.root / "parquet-receipts-v1" / self.day
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / (version*64+".json")
        path.write_text(json.dumps(r))
        return path

    def test_365_dates_and_closed(self):
        self.rows["2026-12-12"] = [self.row()]
        self.rows["2026-12-17"] = [self.row(1)]
        result = self.check(365)
        self.assertEqual(sum(result["counts"].values()), 365)
        self.assertEqual(result["counts"]["CLOSED_WITH_ARCHIVE"], 1)
        self.assertEqual(result["counts"]["SINGLE_RECORD"], 1)
        self.assertEqual(result["counts"]["NO_RECEIPT"], 1)
        self.assertFalse(result["remote_checked_now"])
        self.assertFalse(result["replay_qualified"])
        with self.assertRaises(ValueError):
            self.check(367)

    def test_tied_counts_stay_unresolved_until_pinned(self):
        self.rows[self.day].append(self.row(key="b"))
        self.receipt()
        self.assertEqual(self.check()["counts"], {"SNAPSHOT_REVIEW":1})
        self.assertEqual(self.check(pins={self.day:"a"*32})["counts"], {"RECEIPT_MATCH":1})
        self.assertEqual(self.check(pins={self.day:"b"*32})["counts"], {"STALE_RECEIPT":1})

    def test_untrusted_or_multiple_receipts(self):
        p = self.receipt()
        self.assertEqual(self.check()["counts"], {"RECEIPT_MATCH":1})
        self.receipt(version="d")
        self.assertEqual(self.check()["counts"], {"PARTITION_REVIEW":1})
        p.write_text("bad")
        self.assertEqual(self.check()["counts"], {"RECEIPT_INVALID":1})

    def test_delivery_retries_without_duplicate_success(self):
        notifier = Mock(configured=True)
        notifier.send_text.side_effect = [False, True, True]
        result = self.check()
        def send():
            return summary.deliver_summary(self.root, self.report, result,
                                           notifier=notifier, chat_id="123")
        self.assertEqual(send(), "FAILED")
        self.assertEqual(send(), "SENT")
        self.assertEqual(send(), "UNCHANGED")
        self.report.update(pending=[], completed={self.day:dict(publication="PUBLISHED",sha256="a"*64)})
        self.assertEqual(send(), "SENT")
        self.report["completed"][self.day]["publication"] = "REUSED"
        self.assertEqual(send(), "UNCHANGED")
        self.assertEqual(notifier.send_text.call_count, 3)
        self.assertNotIn("private error", str(notifier.send_text.call_args_list))

    def test_default_off_and_no_catalog(self):
        with patch.dict(os.environ, {}, clear=True):
            result = summarize_daily(self.root, self.report)
            self.assertEqual(result["delivery"], "DISABLED")
            self.assertIn("index unavailable", result["message"])
            self.assertNotIn("checks passed", result["message"])
            os.environ["JOURNAL_TELEGRAM_ENABLED"] = "1"
            self.assertEqual(summarize_daily(self.root, self.report)["delivery"], "UNCONFIGURED")

    def test_closed_day_no_false_success(self):
        self.report.update(calendar="WEEKEND", target="2026-12-19", pending=[])
        result = summary.format_summary(self.report, None)
        self.assertIn("Closed day", result)
        self.assertNotIn("checks passed", result)
        self.assertIn("coverage unverified", result)
