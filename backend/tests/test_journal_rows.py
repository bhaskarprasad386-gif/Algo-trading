from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from app.backtesting import drive_stream_verify as verify
from app.backtesting.journal_rows import RowDigest, remember_rows
from app.backtesting.journal_readiness import journal_readiness


class JournalRowTests(unittest.TestCase):
    day = "2026-12-18"

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.rows = [
            dict(snapshot_id=k*32, manifest_sha256=k*64, manifest_remote="folder/"+k,
                 metadata_status="METADATA_VALID", declared_records=892314,
                 declared_bytes=size)
            for k, size in (("a", 4266893512), ("b", 4201689088))]
        self.catalog = dict(generation=1, sessions={self.day:self.rows})
        for module in ("drive_stream_verify", "journal_readiness"):
            mock = patch("app.backtesting."+module+".lookup_drive_sessions", return_value=self.catalog)
            mock.start()
            self.addCleanup(mock.stop)

    def record(self, row, digest):
        remember_rows(self.root, self.day, row,
                      dict(journal_rows=892314, journal_rows_sha256=digest, sqlite_consistent=True))

    def plan(self):
        return verify.plan_drive_verification(self.root, sessions=[self.day])[self.day]

    def test_complete_evidence_required_and_invalidated(self):
        self.record(self.rows[0], "1"*64)
        with self.assertRaises(verify.SnapshotTie):
            self.plan()
        self.record(self.rows[1], "2"*64)
        with self.assertRaises(verify.SnapshotTie):
            self.plan()
        self.record(self.rows[1], "1"*64)
        self.assertEqual(self.plan(), self.rows[1])
        self.assertEqual(journal_readiness(self.root, end=self.day, days=1)["counts"], {"NO_RECEIPT":1})
        self.rows[0]["manifest_sha256"] = "3"*64
        with self.assertRaises(verify.SnapshotTie):
            self.plan()

    def test_resume_only_missing_audit(self):
        self.record(self.rows[0], "1"*64)

        def audit(state, **kw):
            self.assertEqual(kw["pins"], {self.day:"b"*32})
            self.assertTrue(kw["audit_sqlite"])
            self.record(self.rows[1], "1"*64)

        with patch.object(verify, "verify_drive_sessions", side_effect=audit) as run:
            for _ in range(2):
                self.assertEqual(verify.resolve_journal_tie(
                    self.root, session=self.day, guard=lambda: True), self.rows[1])
            run.assert_called_once()

    def test_all_export_fields_are_bound(self):
        raw = ["source","token","tick",10,None,'{"ltp":1}',"hash",123]
        def digest(row):
            d = RowDigest()
            d.add(row)
            return d.finish(1)
        for index, value in enumerate(raw):
            changed = raw.copy()
            changed[index] = "other" if isinstance(value, str) else 0
            self.assertNotEqual(digest(raw), digest(changed))
        d = RowDigest()
        d.add(raw)
        with self.assertRaises(ValueError):
            d.finish(2)
        with self.assertRaises(ValueError):
            d.add(raw)
