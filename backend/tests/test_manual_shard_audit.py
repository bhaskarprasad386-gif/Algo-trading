"""Manual historical shard inventory is never a retirement authorizer."""
from datetime import date
import importlib.util
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "manual_shard_audit", Path(__file__).resolve().parents[2]
    / "deploy/offline_retention/morning_cleanup_audit.py")
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


class ManualShardAuditTests(unittest.TestCase):
    def test_protect_latest_sidecars_and_never_authorize_healthy_shard(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            paths = [base / f"shared_index_observations_2026_12_{day}.sqlite3"
                     for day in (21, 22, 23)]
            for path in paths:
                with sqlite3.connect(path) as db:
                    db.execute("CREATE TABLE data_catalog(sequence INTEGER)")
                    db.execute("INSERT INTO data_catalog VALUES(7)")
            Path(str(paths[1]) + "-wal").write_bytes(b"uncheckpointed")
            before = {p.name: p.read_bytes() for p in base.iterdir()}
            with patch.object(audit, "_open_handle", return_value=None):
                result = audit.audit(base, today=date(2026, 12, 24))
            reasons = {x["file"]: x["reason"] for x in result["blocked"]}
            self.assertEqual(reasons[paths[0].name], "RETIRE_PROVENANCE_NOT_VERIFIED")
            self.assertEqual(reasons[paths[1].name], "SQLITE_SIDECAR_PRESENT")
            self.assertEqual(reasons[paths[2].name], "LATEST_OR_TODAY")
            self.assertFalse(result["deletion_authorized"])
            self.assertEqual(result["eligible"], [])
            self.assertEqual(before, {p.name: p.read_bytes() for p in base.iterdir()})

    def test_invalid_budget_fails_before_access(self):
        for bad in (0, 61, True):
            with self.assertRaises(ValueError):
                audit.audit("/nonexistent", max_seconds=bad)
