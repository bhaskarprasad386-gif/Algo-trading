from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest

from scripts.archive_native_iv_daily import (
    archive_with_completion, pending_day, REMOTE,
)


class RetryTests(unittest.TestCase):
    def test_completion_only_after_verified_readback_and_requeue(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            source=root/"captures";source.mkdir()
            state=root/"state";state.mkdir()
            today=date(2026,12,22)
            older=date(2026,12,18)
            latest=date(2026,12,21)
            for day in (older,latest,today):
                (source/day.isoformat()).mkdir()
            self.assertEqual(pending_day(source,state,today),latest)
            with patch("scripts.archive_native_iv_daily.archive_day",side_effect=ValueError("readback mismatch")):
                with self.assertRaises(ValueError):
                    archive_with_completion(source,state,latest,None)
            self.assertEqual(pending_day(source,state,today),latest)
            digest="a"*64
            proof=dict(date=latest.isoformat(),status="DRIVE_READBACK_VERIFIED_REST_ONLY",
                       receipts=1,archive_sha256=digest,
                       remote=f"{REMOTE}/{latest.isoformat()}/{digest}/native-iv.jsonl.gz")
            with patch("scripts.archive_native_iv_daily.archive_day",return_value=proof):
                archive_with_completion(source,state,latest,None)
            self.assertEqual(pending_day(source,state,today),older)
            (source/latest.isoformat()/"new_receipt").touch()
            self.assertEqual(pending_day(source,state,today),latest)


if __name__=="__main__":
    unittest.main()
