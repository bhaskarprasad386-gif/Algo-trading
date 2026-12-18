import importlib.util
from pathlib import Path
import sqlite3
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("morning_progress_proof", Path(__file__).with_name("morning_progress_proof.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

class ProgressProofTests(unittest.TestCase):
    def test_missing_controls_fail_closed(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertFalse(mod.verify_progress(Path(d), 10)["ok"])

    def test_invalid_high_watermark(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(mod.verify_progress(Path(d), 0)["reason"], "INVALID_HIGH_WATERMARK")

    def test_unknown_roster_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            base = Path(d)
            ledger = base / "shared_index_observations_arrival_sequence.sqlite3"
            cp = base / "shared_index_observations.sqlite3.consumer-checkpoints.sqlite3"
            with sqlite3.connect(ledger) as db:
                db.execute("create table arrival_stream_identity (singleton integer, stream_id text)")
                db.execute("create table arrival_sequence (source text, timeframe text, last_sequence integer)")
            with sqlite3.connect(cp) as db:
                db.execute("create table shared_index_consumer_checkpoints (consumer_name text, sequence integer)")
            self.assertEqual(mod.verify_progress(base, 10)["reason"], "ROSTER_UNKNOWN")

    def test_control_wal_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            base = Path(d)
            for name in ("shared_index_observations_arrival_sequence.sqlite3",
                         "shared_index_observations.sqlite3.consumer-checkpoints.sqlite3"):
                (base / name).touch()
            (base / "shared_index_observations_arrival_sequence.sqlite3-wal").touch()
            self.assertEqual(mod.verify_progress(base, 10)["reason"], "CONTROL_SIDECAR_PRESENT")

if __name__ == "__main__":
    unittest.main()
