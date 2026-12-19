"""Integration tests using small synthetic SQLite exports and the native runner."""
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from app.backtesting.early_impulse_recorded_bridge import EarlyImpulseSegment
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_replay_router import EARLY_IMPULSE_JOURNAL, replay_routed_archive

STAMP = int(datetime(2026, 12, 17, 5, tzinfo=timezone.utc).timestamp()) * 10**9
SEGMENT = EarlyImpulseSegment("NIFTY", {
    "NSE:NSE:1": "spot", "NSE:NSE:3": "future", "NSE:NSE:4": "cross",
})


class TestJournal(TestCase):
    def archive(self, sequences=(1, 2, 3, 4), corrupt=False, session="2026-12-17"):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        parts = []
        for idx in range(2):
            path = root / f"part{idx}.sqlite"
            with closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE data_catalog(source, timeframe, sequence, "
                           "instrument, timestamp_ns, payload_json, payload_hash)")
                for seq in sequences[idx::2]:
                    stamp = STAMP - seq
                    raw = json.dumps(dict(
                        timestamp_ns=stamp, exchange="NSE", segment="NSE", token=str(seq),
                        instrument_type={2: "option", 3: "future"}.get(seq, "index"),
                        strike=25000 if seq == 2 else None, option_type="CE" if seq == 2 else None,
                        underlying="BANKNIFTY" if seq == 4 else "NIFTY",
                        received_at_monotonic_ns=10**9 + seq, received_at_wall_ns=STAMP + seq,
                        exchange_timestamp_ns=stamp, ltp=25000.0,
                    ))
                    db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)", (
                        "shared-index-runner", "tick", seq, f"NSE:NSE:{seq}", stamp,
                        raw, "bad" if corrupt else sha256(raw.encode()).hexdigest()))
                db.commit()
            data = path.read_bytes()
            parts.append(dict(name=path.name, bytes=len(data), sha256=sha256(data).hexdigest()))
        (root / "manifest.json").write_text(json.dumps(dict(version=1, session=session, parts=parts)))
        return CacheEntry(root, session, len(parts), sum(p["bytes"] for p in parts), False)

    def replay(self, entry, **kwargs):
        return replay_routed_archive(entry, source_kind=EARLY_IMPULSE_JOURNAL,
                                     segment=SEGMENT, **kwargs)

    def test_native_runner_keeps_interleaved_ticks_in_arrival_order(self):
        report = self.replay(self.archive())
        self.assertEqual(report["counts"]["records"], 4)
        self.assertEqual(report["journal_audit"]["missing_sequences"], 0)
        self.assertEqual(report["replay_route"]["scanner"], "early-impulse")
        self.assertFalse(report["live_accuracy_verified"])

    def test_real_gap_reported(self):
        report = self.replay(self.archive((1, 3, 4)))
        self.assertEqual(report["counts"]["sequence_gaps"], 1)
        self.assertEqual(report["journal_audit"]["missing_sequences"], 1)

    def test_invalid_exports(self):
        for args, message in [
            (dict(sequences=(1, 1, 3, 4)), "duplicate"),
            (dict(sequences=(1, 2, 3)), "missing required"),
            (dict(corrupt=True), "hash mismatch"),
            (dict(session="2026-12-16"), "outside manifest"),
        ]:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                self.replay(self.archive(**args))

    def test_no_silent_truncation_or_cross_scanner_flags(self):
        entry = self.archive()
        with self.assertRaisesRegex(ValueError, "row limit"):
            self.replay(entry, max_rows=3)
        with self.assertRaisesRegex(ValueError, "not applicable"):
            self.replay(entry, advanced_entry=True)
        with self.assertRaisesRegex(ValueError, "segment required"):
            replay_routed_archive(entry, source_kind=EARLY_IMPULSE_JOURNAL)

    def test_sidecar_rejected(self):
        entry = self.archive()
        (entry.path / "part0.sqlite-wal").touch()
        with self.assertRaisesRegex(ValueError, "sidecars"):
            self.replay(entry)
