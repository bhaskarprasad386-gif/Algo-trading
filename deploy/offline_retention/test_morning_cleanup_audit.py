"""Regression tests for fail-closed morning audit; uses only temporary files."""
import datetime as dt
import importlib.util
from pathlib import Path
import sqlite3
import tempfile
import unittest
from zoneinfo import ZoneInfo
from unittest.mock import patch

MODULE = Path(__file__).with_name("morning_cleanup_audit.py")
spec = importlib.util.spec_from_file_location("morning_cleanup_audit", MODULE)
audit_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit_module)
IST = ZoneInfo("Asia/Kolkata")
NOW = dt.datetime(2026, 12, 17, 5, 45, tzinfo=IST)

def make_db(folder, date, rows=1):
    path = Path(folder) / ("shared_index_observations_" + date + ".sqlite3")
    with sqlite3.connect(path) as db:
        db.execute("create table data_catalog (sequence integer)")
        db.executemany("insert into data_catalog values (?)", [(i,) for i in range(rows)])
    return path

def reason(result, name):
    return next(x["reason"] for x in result["blocked"] if x.get("file") == name)

class MorningAuditTests(unittest.TestCase):
    def test_outside_window_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            result = audit_module.audit(NOW.replace(hour=8), Path(d))
            self.assertEqual(result["blocked"][0]["reason"], "OUTSIDE_MORNING_WINDOW")

    def test_weekend_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            result = audit_module.audit(NOW + dt.timedelta(days=2), Path(d))
            self.assertEqual(result["blocked"][0]["reason"], "OUTSIDE_MORNING_WINDOW")

    def test_latest_and_today_protected(self):
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16")
            today = make_db(d, "2026_12_17")
            with patch.object(audit_module, "open_handle_status", return_value=None):
                result = audit_module.audit(NOW, Path(d))
            self.assertEqual(reason(result, today.name), "LATEST_OR_TODAY")
            self.assertEqual(reason(result, old.name), "CONTROL_PROOF_FAILED")
            self.assertEqual(result["eligible"], [])
            self.assertTrue(old.exists() and today.exists())

    def test_wal_sidecar_blocks_even_if_database_looks_complete(self):
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16")
            make_db(d, "2026_12_17")
            Path(str(old) + "-wal").write_bytes(b"pending")
            result = audit_module.audit(NOW, Path(d))
            self.assertEqual(reason(result, old.name), "SQLITE_SIDECAR_PRESENT")
            self.assertTrue(old.exists())

    def test_open_historical_database_file_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16")
            make_db(d, "2026_12_17")
            with old.open("rb"):
                # The real /proc scan may be incomplete on restricted CI hosts.
                # Preserve fail-closed behavior while testing the open-file branch.
                with patch.object(audit_module, "open_handle_status", return_value="DATABASE_OPEN_BY_PROCESS"):
                    result = audit_module.audit(NOW, Path(d))
                self.assertEqual(reason(result, old.name), "DATABASE_OPEN_BY_PROCESS")
            self.assertTrue(old.exists())

    def test_incomplete_fd_scan_blocks(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16")
            make_db(d, "2026_12_17")
            with patch.object(audit_module, "open_handle_status", return_value="PROCESS_FD_SCAN_INCOMPLETE"):
                result = audit_module.audit(NOW, Path(d))
            self.assertEqual(reason(result, old.name), "PROCESS_FD_SCAN_INCOMPLETE")

    def test_empty_old_database_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16", rows=0)
            make_db(d, "2026_12_17")
            with patch.object(audit_module, "open_handle_status", return_value=None):
                result = audit_module.audit(NOW, Path(d))
            self.assertEqual(reason(result, old.name), "DATABASE_UNVERIFIED")

    def test_corrupt_old_database_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            old = Path(d) / "shared_index_observations_2026_12_16.sqlite3"
            old.write_bytes(b"not sqlite")
            make_db(d, "2026_12_17")
            with patch.object(audit_module, "open_handle_status", return_value=None):
                result = audit_module.audit(NOW, Path(d))
            self.assertEqual(reason(result, old.name), "DATABASE_UNVERIFIED")

    def test_never_mutates_old_shard(self):
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16")
            make_db(d, "2026_12_17")
            before = old.read_bytes()
            result = audit_module.audit(NOW, Path(d))
            self.assertEqual(old.read_bytes(), before)
            self.assertEqual(result["eligible"], [])

    def test_verified_archive_still_never_authorizes_deletion(self):
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16")
            make_db(d, "2026_12_17")
            with patch.object(audit_module, "open_handle_status", return_value=None), \
                 patch.object(audit_module, "verify_progress", return_value={"ok": True}), \
                 patch.object(audit_module, "verify_physical_evidence", return_value={
                     "ok": True, "manifest": "test-manifest"}) as archive:
                result = audit_module.audit(NOW, Path(d), verify_archive=True)
                archive.assert_called_once()
            self.assertEqual(reason(result, old.name), "ARCHIVE_VERIFIED_RETIRE_LEASE_REQUIRED")
            self.assertEqual(result["eligible"], [])
            self.assertTrue(old.exists())

    def test_archive_not_contacted_without_opt_in(self):
        with tempfile.TemporaryDirectory() as d:
            old = make_db(d, "2026_12_16")
            make_db(d, "2026_12_17")
            with patch.object(audit_module, "open_handle_status", return_value=None), \
                 patch.object(audit_module, "verify_progress", return_value={"ok": True}), \
                 patch.object(audit_module, "verify_physical_evidence") as archive:
                result = audit_module.audit(NOW, Path(d))
                archive.assert_not_called()
            self.assertEqual(reason(result, old.name), "RETIRE_PROVENANCE_NOT_VERIFIED")

if __name__ == "__main__":
    unittest.main()

