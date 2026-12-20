from datetime import datetime
import json
from pathlib import Path
import sqlite3
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from app.backtesting import journal_audit as audit


class AuditTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "test.sqlite3"
        conn = sqlite3.connect(self.db)
        self.addCleanup(conn.close)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE data_catalog(source,timeframe,instrument,payload_json)")
        self.conn = conn
        self.snap = SimpleNamespace(session="2026-12-19", database=self.db.name, records=2)
        self.add("2026-12-18")
        self.add("2026-12-18")

    def add(self, day):
        stamp = int(datetime.fromisoformat(day).replace(tzinfo=audit.IST).timestamp()) if day else None
        raw = json.dumps(dict(payload=dict(last_traded_timestamp=stamp), received=time.time_ns()))
        self.conn.execute("INSERT INTO data_catalog VALUES('shared-index-runner','tick','X',?)", (raw,))
        self.conn.commit()

    def inspect(self):
        return audit._inspect(self.db, self.snap, lambda: True, time.monotonic()+10)

    def test_prior_only_in_wal(self):
        result = self.inspect()
        self.assertEqual(result["distinct_broker_payloads"], 1)
        self.assertEqual(result["trade_evidence"], "PRIOR_TRADES_ONLY")
        self.assertFalse(result["replay_qualified"])
        self.assertEqual(result["audit_status"], "CLOSED_PRIOR_ONLY")
        self.assertEqual(result["repeated_payload_rows"], 1)
        self.add("2026-12-18")
        self.snap.records = 3
        self.assertEqual(result["payload_set_sha256"], self.inspect()["payload_set_sha256"])
        self.conn.execute("UPDATE data_catalog SET instrument='Y'")
        self.conn.commit()
        self.assertNotEqual(result["payload_set_sha256"], self.inspect()["payload_set_sha256"])
        with self.assertRaises(ValueError):
            audit.format_journal_audit(self.snap.session, result)
        result["payload_sha256_verified"] = True
        self.assertIn("Same day 0", audit.format_journal_audit(self.snap.session, result))

    def test_mixed_evidence(self):
        for day in ["2026-12-19", "2026-12-20", None]:
            self.add(day)
        with self.assertRaisesRegex(ValueError, "count"):
            self.inspect()
        self.snap.records = 5
        result = self.inspect()
        self.assertEqual(result["audit_status"], "CLOSED_REVIEW")
        self.assertEqual(result["same_day_trade_rows"], 1)
        self.assertEqual(result["later_trade_rows"], 1)
        self.assertEqual(result["unknown_trade_rows"], 1)
        self.assertEqual(result["coverage_status"], "UNKNOWN")

    def test_reserve_and_partial_cleanup(self):
        self.snap.components = [SimpleNamespace(filename=self.db.name, uncompressed_bytes=4096)]
        before = set(self.root.iterdir())

        def fail(part, guard, deadline, write):
            write(b"partial")
            raise ValueError("broken download")

        with patch.object(audit.shutil, "disk_usage", return_value=SimpleNamespace(free=audit.RESERVE)):
            with self.assertRaises(OSError):
                audit.audit_snapshot(self.root, self.snap, lambda: True, time.monotonic()+10, fail)
        with patch.object(audit.shutil, "disk_usage", return_value=SimpleNamespace(free=2*audit.RESERVE)):
            with self.assertRaisesRegex(ValueError, "broken"):
                audit.audit_snapshot(self.root, self.snap, lambda: True, time.monotonic()+10, fail)
        self.assertEqual(before, set(self.root.iterdir()))
