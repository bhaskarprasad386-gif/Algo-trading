"""Daily-shard diagnostic extraction, preserving arrival identities."""
import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from app.backtesting import early_impulse_recorded_sample as sample
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord


class RecordedSampleTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.work = self.root / "work"
        self.work.mkdir()
        self.path = self.root / "journal.sqlite3"
        self.day = date(2026, 12, 3)
        self.start = sample._time_ns(self.day, 9, 15)

    def record(self, seq, offset, underlying, kind, token):
        stamp = self.start + offset * sample.NS
        key = InstrumentKey("NSE" if kind == "index" else "NFO",
                            "NSE" if kind == "index" else "NFO", str(token))
        r = MarketDataRecord(key, f"{underlying}-{kind}", InstrumentType(kind),
                             stamp, exchange_timestamp_ns=stamp,
                             received_at_wall_ns=stamp, received_at_monotonic_ns=stamp,
                             underlying=underlying, expiry="2026-12-31" if kind == "future" else None,
                             ltp=100)
        return ("shared-index-runner", key.value, "tick", stamp, json.dumps(r.as_dict()), seq)

    def create(self, rows):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("CREATE TABLE data_catalog (source TEXT,instrument TEXT,timeframe TEXT,"
                       "timestamp_ns INTEGER,payload_json TEXT,sequence INTEGER)")
            db.execute("CREATE INDEX idx_data_catalog_source_instrument_timeframe_sequence "
                       "ON data_catalog(source,instrument,timeframe,sequence)")
            db.execute("CREATE INDEX idx_data_catalog_source_timeframe_ts "
                       "ON data_catalog(source,timeframe,timestamp_ns,instrument,sequence)")
            db.executemany("INSERT INTO data_catalog VALUES (?,?,?,?,?,?)", rows)
            db.commit()

    def sample(self):
        messages = []
        before = hashlib.sha256(self.path.read_bytes()).hexdigest()
        reports = sample.sample_shard(self.path, self.day, self.work,
                                      emit=lambda label, data: messages.append((label, data)))
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(), before)
        self.assertEqual(list(self.work.iterdir()), [])
        return reports, messages

    def test_large_discontinuity_preserved_and_late_arrival_included(self):
        rows = []
        for base in (1, 10**12):
            rows.extend([self.record(base, 1, "NIFTY", "index", 1),
                         self.record(base+1, -1, "BANKNIFTY", "index", 2),
                         self.record(base+2, 2, "BANKNIFTY", "index", 2),
                         self.record(base+3, 3, "NIFTY", "future", 3),
                         self.record(base+4, 4, "BANKNIFTY", "future", 4)])
        self.create(rows)
        reports, messages = self.sample()
        self.assertEqual(len(reports), 2)
        ranges = [m for label, m in messages if label == "EXACT_SHARD_RANGE"]
        self.assertEqual([r["range"] for r in ranges], [[1,5],[10**12,10**12+4]])
        self.assertEqual([r["extra_rows"] for r in ranges], [1,1])
        self.assertEqual([r["unresolved_sequence_positions"] for r in ranges], [0,0])
        self.assertTrue(all(r["status"] == "INSUFFICIENT_COMPARABLE_OUTCOMES" for r in reports))

    def test_sequence_gap_not_filled_and_one_underlying_missing_future(self):
        self.create([self.record(1, 1, "NIFTY", "index", 1),
                     self.record(3, 2, "BANKNIFTY", "index", 2),
                     self.record(4, 3, "NIFTY", "future", 3)])
        reports, messages = self.sample()
        self.assertEqual(len(reports), 1)
        self.assertEqual(set(reports[0]["profiles"]), {"NIFTY:CORE_ONLY"})
        self.assertEqual(reports[0]["counts"]["NIFTY"]["sequence_gaps"], 1)
        self.assertEqual(next(m for l,m in messages if l=="EXACT_SHARD_RANGE")["unresolved_sequence_positions"], 1)
        self.assertEqual(next(m for l,m in messages if l=="CORE_ROLES_BLOCKED")["underlyings"], ["BANKNIFTY"])

    def test_duplicate_sequence_and_oversized_ranges_fail_closed(self):
        for rows in ([1,1], [None], [0], [1,2,300000,300001]):
            with self.assertRaises(ValueError):
                sample._sequence_partitions(rows)
        with patch.object(sample, "MAX_PARTITIONS", 1):
            with self.assertRaises(ValueError):
                sample._sequence_partitions([1,10**12])

    def test_bounded_fixed_windows_and_empty_shard(self):
        span=480*sample.NS
        self.assertEqual(len(sample._windows(1, span)), 1)
        windows=sample._windows(1,4*span)
        self.assertEqual(len(windows),3)
        self.assertTrue(all(b<=c for (_,b),(c,_) in zip(windows, windows[1:])))
        self.create([])
        self.assertEqual(self.sample()[0], [])
