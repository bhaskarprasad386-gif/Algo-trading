from datetime import date
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from app.backtesting import drive_parquet as drive
from app.backtesting import journal_daily as daily


class DailyTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        mock = patch.object(daily, "refresh_drive_catalog")
        self.refresh = mock.start()
        self.addCleanup(mock.stop)

    def test_interrupt_and_weekend_resume(self):
        with self.assertRaises(daily.RefreshDeferred):
            daily.run_daily(self.root, today=date(2026, 12, 19), guard=lambda: False)
        self.refresh.assert_not_called()
        item = dict(publication="PUBLISHED", parquet={"sha256": "a"*64})
        with patch.object(daily, "verify_drive_sessions", return_value={"2026-12-18":item}) as job:
            r = daily.run_daily(self.root, today=date(2026, 12, 20), guard=lambda: True)
            self.assertFalse(r["pending"])
            self.assertEqual(list(r["completed"]), ["2026-12-18"])
            daily.run_daily(self.root, today=date(2026, 12, 20), guard=lambda: True)
            self.assertEqual(job.call_count, 1)

    def test_failed_day_survives_later_success(self):
        for day in (18, 19):
            with self.assertRaises(daily.RefreshDeferred):
                daily.run_daily(self.root, today=date(2026, 12, day), guard=lambda: False)
        item = dict(publication="REUSED", parquet={"sha256":"a"*64})
        with patch.object(daily, "verify_drive_sessions", side_effect=[
                drive.VerificationError("ambiguous"), {"2026-12-18":item}]):
            result = daily.run_daily(self.root, today=date(2026, 12, 20), guard=lambda: True)
            self.assertEqual(result["pending"], ["2026-12-17"])
            self.assertEqual(result["review"], {"2026-12-17":"ambiguous"})

    def test_lock_exclusion(self):
        with drive.publication_lock(self.root):
            with self.assertRaises(drive.VerificationError):
                with drive.publication_lock(self.root):
                    self.fail("concurrent publisher")
        with drive.publication_lock(self.root):
            pass

    def test_changed_manifest_and_hash_fallback(self):
        day = "2026-12-18"
        digest = hashlib.sha256(b"abc").hexdigest()
        snap = SimpleNamespace(session=day, records=42)
        r = dict(session=day, records=42, manifest_sha256="a"*64, sha256=digest,
                 block_size=drive.BLOCK, blocks=[digest], readback_verified=True, bytes=3)
        r["remote"] = drive._remote(r)
        folder = self.root / "parquet-receipts-v1" / day
        folder.mkdir(parents=True)
        (folder / (digest+".json")).write_text(json.dumps(r))

        def transfer(cmd, guard, deadline, consume, **kwargs):
            consume(b'{"Size":3,"IsDir":false}' if cmd[1]=="lsjson" else b"abc")
            return True

        with patch.object(drive, "_transfer", side_effect=transfer) as io:
            self.assertIsNone(drive.resume_partition(self.root, snap, "b"*64, lambda: True, 10))
            io.assert_not_called()
            result = drive.resume_partition(self.root, snap, "a"*64, lambda: True, 10)
            self.assertEqual(result["resume_check"], "STREAM_SHA256")
            self.assertEqual(io.call_count, 2)

    def test_unknown_calendar_never_published(self):
        r = daily.run_daily(self.root, today=date(2027, 1, 6), guard=lambda: True)
        self.assertEqual(r["review"], {"2027-01-05":"UNKNOWN"})
        self.refresh.assert_not_called()
