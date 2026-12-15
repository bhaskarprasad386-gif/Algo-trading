"""Detached snapshot fixtures; never access the live runner or database."""
from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.reconcile_iv_projection import COLUMNS, EvidenceError, reconcile


class TestProjectionReconciliation(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.journal = self.root / "journal.db"
        self.projection = self.root / "projection.csv"
        self.manifest = self.root / "manifest.json"
        self.rows = []
        self.raw = []
        self.contracts = []
        for i in range(26):
            token = str(1000 + i)
            strike, side = 22000 + (i // 2) * 50, ("CE", "PE")[i % 2]
            contract = {"token": token, "strike": strike, "option_type": side}
            self.contracts.append(contract)
            identity = {**contract, "underlying": "NIFTY", "expiry": "2026-12-10"}
            self.raw.append({**identity, "exchange": "NFO", "segment": "NFO", "instrument_type": "option",
                             "timestamp_ns": 150, "exchange_timestamp_ns": 150,
                             "ltp": 100, "bid": 99, "ask": 101, "volume": 20, "oi": 1200})
            self.rows.append({**identity, "source_timestamp_ns": 150,
                              "sampled_at_ns": 155, "spot_timestamp_ns": 149,
                              "iv": 14.5, "iv_source": "ANGEL_ONE", "iv_timestamp_ns": 151,
                              "ltp": 100, "bid": 99, "ask": 101, "volume": 20,
                              "oi": 1200, "oi_timestamp_ns": 150})
        self.checkpoint = 100
        self.start = 100
        self.floor = 50
        self.maximum = 250000

    def _spec(self, path):
        return {"path": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}

    def _write(self):
        if self.journal.exists():
            self.journal.unlink()
        with sqlite3.connect(self.journal) as con:
            con.execute("CREATE TABLE data_catalog(source TEXT,instrument TEXT,timeframe TEXT,timestamp_ns INTEGER,sequence INTEGER,payload_json TEXT,payload_hash TEXT)")
            for seq, row in enumerate(self.raw, 1):
                payload = json.dumps(row, sort_keys=True)
                con.execute("INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?)",
                            ("shared-index-runner", "NFO:NFO:" + row["token"], "tick",
                             row["timestamp_ns"], seq, payload, hashlib.sha256(payload.encode()).hexdigest()))
        con.close()
        with self.projection.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=sorted(COLUMNS))
            writer.writeheader()
            writer.writerows(self.rows)
        self.manifest.write_text(json.dumps({"schema_version": 1, "underlying": "NIFTY",
            "expiry": "2026-12-10", "contracts": self.contracts, "start_ns": self.start,
            "end_ns": 200, "projection_retained_from_ns": self.floor, "captured_at_ns": 250,
            "checkpoint_sequence": self.checkpoint, "max_rows": self.maximum,
            "stable_roster_and_settled_capture": True,
            "journal_shards": [self._spec(self.journal)], "projection_csv": self._spec(self.projection)}))

    def test_matching_complete_scope_is_not_production_certification(self):
        self._write()
        before = self.journal.read_bytes()
        report = reconcile(self.manifest)
        self.assertEqual(report["status"], "SCOPED_SOURCE_PROJECTION_MATCH")
        self.assertEqual(report["matched_source_identities"], 26)
        self.assertFalse(report["production_certified"])
        self.assertFalse(report["historical_strategy_accepted"])
        self.assertEqual(before, self.journal.read_bytes())

    def test_missing_duplicate_and_mismatched_values(self):
        self.rows.pop()
        self.rows.append(dict(self.rows[0]))
        self.rows[1]["ltp"] = 101
        self._write()
        report = reconcile(self.manifest)
        self.assertEqual(report["status"], "SCOPED_RECONCILIATION_INCOMPLETE")
        self.assertEqual(report["counts"]["missing_projection"], 1)
        self.assertEqual(report["counts"]["duplicate_projection_identity"], 1)
        self.assertEqual(report["counts"]["projection_value_mismatch"], 1)

    def test_conflicting_source_identity_never_silently_last_wins(self):
        self.raw.append({**self.raw[0], "ltp": 101})
        self._write()
        report = reconcile(self.manifest)
        self.assertEqual(report["counts"]["conflicting_raw_identity"], 1)
        self.assertEqual(report["counts"]["projection_ambiguous_raw"], 1)

    def test_uncommitted_checkpoint_tail_is_not_missing_projection(self):
        self.checkpoint = 25
        self._write()
        report = reconcile(self.manifest)
        self.assertEqual(report["counts"]["raw_ahead_of_checkpoint"], 1)
        self.assertEqual(report["counts"]["projection_ahead_of_checkpoint"], 1)
        self.assertNotIn("missing_projection", report["counts"])

    def test_retention_scope_and_row_cap_fail_closed(self):
        self.floor = 101
        self._write()
        with self.assertRaises(EvidenceError):
            reconcile(self.manifest)
        self.floor = 50
        self.maximum = 10
        self._write()
        with self.assertRaises(EvidenceError):
            reconcile(self.manifest)

    def test_carried_oi_and_missing_iv_are_allowed_without_fabrication(self):
        self.raw[0]["oi"] = None
        self.rows[0].update(oi_timestamp_ns=140, iv="", iv_timestamp_ns="", iv_source="DISABLED")
        self._write()
        report = reconcile(self.manifest)
        self.assertEqual(report["matched_source_identities"], 26)

    def test_raw_without_exchange_time_and_non_native_iv_are_not_certified(self):
        self.raw[0]["exchange_timestamp_ns"] = None
        self.rows[1]["iv_source"] = "LOCAL_MODEL"
        self._write()
        report = reconcile(self.manifest)
        self.assertEqual(report["counts"]["raw_identity_or_provenance_error"], 1)
        self.assertEqual(report["counts"]["projection_provenance_error"], 1)

    def test_hash_mismatch_and_sidecar_fail_closed(self):
        self._write()
        self.projection.write_text("changed")
        with self.assertRaises(EvidenceError):
            reconcile(self.manifest)
        self._write()
        Path(str(self.journal) + "-wal").touch()
        with self.assertRaises(EvidenceError):
            reconcile(self.manifest)

    def test_empty_scope_cannot_pass(self):
        self.raw.clear()
        self.rows.clear()
        self._write()
        report = reconcile(self.manifest)
        self.assertEqual(report["counts"]["contracts_without_scoped_raw"], 26)
        self.assertEqual(report["status"], "SCOPED_RECONCILIATION_INCOMPLETE")

    def test_missing_roster_pair_is_rejected(self):
        self.contracts[-1]["option_type"] = "CE"
        self._write()
        with self.assertRaises(EvidenceError):
            reconcile(self.manifest)


if __name__ == "__main__":
    unittest.main()
