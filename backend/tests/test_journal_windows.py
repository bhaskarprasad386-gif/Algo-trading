from datetime import date
import tempfile
from pathlib import Path
import json
import unittest
from unittest.mock import patch

from app.backtesting.journal_daily import queue_backfill
from app.backtesting.journal_coverage import _midnight
from app.backtesting.journal_summary import format_summary
from app.backtesting.journal_windows import (
    CoreMinutes, MINUTE, common_windows, read_common_batches, gap_evidence, reported_outages,
)


class WindowTests(unittest.TestCase):
    day = "2026-12-18"

    def test_reported_cause_only_for_absent_minutes(self):
        incidents = reported_outages(self.day)["NFO:NFO:58872"]
        result = gap_evidence({555, 557, 841}, incidents)
        self.assertEqual(result["source_data_missing"], ["09:15-09:16","09:17-09:18"])
        self.assertEqual(result["unexplained"], ["14:01-14:02"])
        self.assertFalse(reported_outages("2026-12-17"))
        self.assertIsNone(gap_evidence(set(), incidents)["attribution"])

    def test_summary_preserves_gap_warning(self):
        core = CoreMinutes(self.day, 0)
        for name, spot, future in [("NIFTY","99926000","58875"), ("BANKNIFTY","99926009","58872")]:
            for minute in range(555,930):
                core.observe("NSE:NSE:"+spot, minute*MINUTE, dict(
                    token=spot, underlying=name, instrument_type="index"))
                if minute >= 840:
                    core.observe("NFO:NFO:"+future, minute*MINUTE, dict(
                        token=future, underlying=name, instrument_type="future", expiry="2026-12-29"))
        info = core.finish()
        self.assertEqual(info["common_minutes"],90)
        self.assertEqual(info["common_ranges"],["14:00-15:30"])
        text = format_summary(dict(target=self.day, calendar="REGULAR", pending=[],
                                   completed={self.day:dict(core_minutes=info)}))
        self.assertIn("SOURCE_DATA_MISSING (operator) 09:15-14:00",text)
        self.assertIn("90/375",text)
        self.assertEqual(CoreMinutes(self.day, 0).finish()["status"],"ROSTER_REVIEW")

    def test_disjoint_windows_and_digest_pin(self):
        base = _midnight(self.day)
        report = dict(session=self.day, sha256="a"*64, start_ist="09:15",end_ist_exclusive="09:20",
                      instruments={"A":dict(first_ns=base+555*MINUTE,window_rows=4,
                                            window_empty_ranges=["09:17-09:18"]),
                                   "B":dict(first_ns=base+556*MINUTE+1,window_rows=4,
                                            window_empty_ranges=["09:15-09:16"])})
        windows = common_windows(report,["A","B"])
        self.assertEqual([w["minutes"] for w in windows],[1,2])
        self.assertEqual(windows[0]["start_ns"],base+556*MINUTE+1)
        self.assertFalse(common_windows(report,["C"]))
        with self.assertRaises(ValueError):
            list(read_common_batches(report,instruments=["A"],guard=lambda:True,
                                     receipt=dict(session=self.day,sha256="b"*64)))
        with patch("app.backtesting.drive_parquet.read_drive_batches",return_value=["chunk"]) as read:
            chunks=list(read_common_batches(report,instruments=["A","B"],guard=lambda:True,state_dir="."))
            self.assertEqual(len(chunks),2)
            self.assertEqual(read.call_args.kwargs["pins"],{self.day:"a"*64})

    def test_backfill_is_idempotent_and_queue_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            for _ in range(2):
                result=queue_backfill(tmp,start="2026-12-16",end="2026-12-19",today=date(2026,12,20))
                self.assertFalse(result["published"])
                self.assertEqual(result["skipped"],{"2026-12-19":"WEEKEND"})
            self.assertEqual(json.loads((Path(tmp)/"daily-v1"/"pending.json").read_text()),
                             ["2026-12-16","2026-12-17","2026-12-18"])
            with self.assertRaises(ValueError):
                queue_backfill(tmp,start="2026-12-20",end="2026-12-20",today=date(2026,12,20))

    def test_current_session_warning_survives_backfill(self):
        items = {f"2026-12-{i:02}": {"core_minutes": {
                    "status":"ROSTER_REVIEW", "roster_review":["NIFTY future"]}}
                 for i in range(1, 19)}
        text = format_summary(dict(target=self.day, calendar="REGULAR", pending=[], completed=items))
        self.assertIn("18 sessions", text)
        self.assertIn("2026-12-18 • Check token roster", text)

    def test_no_unpinned_drive_reads(self):
        with self.assertRaisesRegex(ValueError,"digest"):
            list(read_common_batches({"sha256":None},instruments=["A"],guard=lambda:True,state_dir="."))
