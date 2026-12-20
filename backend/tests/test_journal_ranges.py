from datetime import date, timedelta
import hashlib
import tempfile
from pathlib import Path
import time
import unittest
from unittest.mock import patch

from app.backtesting import drive_parquet as drive
from app.backtesting.drive_catalog_refresh import RefreshDeferred
from app.backtesting.drive_stream_verify import VerificationError


class RangeTest(unittest.TestCase):
    def test_cross_block_cache_and_corruption(self):
        data = b"0123456789abcdefghi"
        receipt = dict(remote="test", bytes=len(data), blocks=[
            hashlib.sha256(data[i:i+4]).hexdigest() for i in range(0, len(data), 4)])
        calls = []

        def transfer(cmd, guard, deadline, consume):
            start = int(cmd[cmd.index("--offset")+1])
            count = int(cmd[cmd.index("--count")+1])
            calls.append(start)
            consume(data[start:start+count])

        with patch.object(drive, "BLOCK", 4), patch.object(drive, "CACHE_BLOCKS", 2), \
                patch.object(drive, "_transfer", transfer):
            with drive._Ranges(receipt, lambda: True) as stream:
                stream.seek(3)
                self.assertEqual(stream.read(3), b"345")
                stream.seek(4)
                self.assertEqual(stream.read(2), b"45")
                self.assertEqual(calls, [0, 4])
                stream.seek(-3, 2)
                self.assertEqual(stream.read(8), b"ghi")
                self.assertEqual(len(stream.cache), 2)
                stream.seek(0)
                data = b"BAD!" + data[4:]
                with self.assertRaises(VerificationError):
                    stream.read(1)
            self.assertFalse(stream.cache)

    def test_no_receipt_on_failed_readback(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "a.parquet"
            path.write_bytes(b"abc")
            r = dict(session="2026-12-18", records=1, sha256=hashlib.sha256(b"abc").hexdigest(),
                     manifest_sha256="a"*64, path=str(path), bytes=3)

            def transfer(cmd, guard, deadline, consume=None):
                if consume:
                    consume(b"xyz")

            with patch.object(drive, "_transfer", transfer), self.assertRaises(VerificationError):
                drive.publish_partition(tmp, r, lambda: True, time.monotonic()+10)
            self.assertFalse(list(Path(tmp).rglob("*.json")))
            with self.assertRaises(RefreshDeferred):
                drive.publish_partition(tmp, r, lambda: False, time.monotonic()+10)

    def test_365_dates_one_reader_at_a_time(self):
        days = [(date(2026, 1, 1)+timedelta(days=i)).isoformat() for i in range(365)]
        previous = []

        def lookup(state, day, pin):
            return {"session": day, "sha256": "f"*64}

        def select(stream, receipt, *args):
            if previous:
                self.assertTrue(previous.pop().closed)
            previous.append(stream)
            yield receipt["session"]

        with patch.object(drive, "_receipt", lookup), patch.object(drive, "_select", select):
            rows = list(drive.read_drive_batches(".", sessions=days[::-1], guard=lambda: True,
                                                start_ns=0, end_ns=1))
            self.assertEqual(rows, days)
            self.assertTrue(previous[0].closed)

    def test_missing_date_stops_before_transfer(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(drive, "_transfer") as transfer:
            with self.assertRaises(VerificationError):
                list(drive.read_drive_batches(tmp, sessions=["2026-12-18"],
                                              guard=lambda: True, start_ns=0, end_ns=1))
            transfer.assert_not_called()

    def test_publication_is_explicit(self):
        from app.backtesting.drive_stream_verify import verify_drive_sessions
        with self.assertRaises(TypeError):
            verify_drive_sessions(".", sessions=["2026-12-18"], guard=lambda: True,
                                  publish_parquet="false")
