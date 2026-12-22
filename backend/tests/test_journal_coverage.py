import json
import unittest
from unittest.mock import patch

from app.backtesting import journal_coverage as api
from app.backtesting.drive_catalog_refresh import RefreshDeferred


class Column(list):
    def to_pylist(self):
        return list(self)


class Batch(dict):
    def column(self, field):
        return self[field]


class CoverageTests(unittest.TestCase):
    day = "2026-12-18"

    def batch(self, data):
        result = Batch({k:Column() for k in api.COLUMNS})
        for instrument, minute in data:
            stamp = api._midnight(self.day) + minute * api.MINUTE
            result["instrument"].append(instrument)
            result["timestamp_ns"].append(stamp)
            result["payload_json"].append(json.dumps(dict(token=instrument,
                                                         exchange_timestamp_ns=stamp)))
        return result

    def audit(self, data, **kw):
        return api.instrument_coverage([self.batch(data)], session=self.day, start="09:15",
                                       end="09:20", guard=lambda:True, **kw)

    def test_dynamic_intervals_and_missing_instrument(self):
        r = self.audit([("A",554),("A",555),("A",555),("A",557),("A",559),("A",560)],
                       expected={"A":[("09:15","09:16"),("09:17","09:18")],
                                 "B":[("09:18","09:20")]})
        a = r["instruments"]["A"]
        self.assertEqual((a["day_rows"], a["window_rows"], a["observed_minutes"]), (6,4,3))
        self.assertEqual(a["expectation"], "OBSERVED")
        self.assertEqual(a["internal_empty_ranges"], ["09:16-09:17","09:18-09:19"])
        self.assertEqual(a["max_gap_ns"], 2*api.MINUTE)
        self.assertEqual(r["instruments"]["B"]["expectation"], "MISSING")
        self.assertEqual(r["missing_any_required_ranges"], ["09:18-09:20"])
        self.assertEqual(r["coverage_status"], "GAPS")
        self.assertFalse(r["replay_qualified"])

    def test_aggregate_can_hide_missing_token(self):
        r = self.audit([("A",555),("A",556),("B",557),("B",558),("B",559)],
                       expected={k:[("09:15","09:20")] for k in "AB"})
        self.assertEqual(r["all_required_observed_minutes"], 0)
        self.assertEqual(r["instruments"]["B"]["missing_expected_ranges"], ["09:15-09:17"])
        self.assertEqual(r["instruments"]["B"]["internal_empty_minutes"], 0)

    def test_no_automatic_option_expectations(self):
        r = self.audit([("C",560)])
        self.assertEqual(r["coverage_status"], "UNSPECIFIED")
        self.assertIsNone(r["instruments"]["C"]["missing_expected_ranges"])
        self.assertEqual(r["instruments"]["C"]["window_rows"], 0)

    def test_reject_invalid_session_or_order(self):
        for data in [[("C",1440)], [("A",556),("A",555)]]:
            with self.assertRaises(ValueError):
                self.audit(data)
        with self.assertRaises(ValueError):
            self.audit([],expected={"B":[("09:00","09:16")]})

    def test_guard_and_identity(self):
        batch = self.batch([("A",555)])
        args = dict(session=self.day,start="09:15",end="09:20")
        with self.assertRaises(RefreshDeferred):
            api.instrument_coverage([batch], guard=lambda: False, **args)
        for item in (dict(token="B"),dict(token="A",exchange_timestamp_ns=1)):
            batch["payload_json"][0] = json.dumps(item)
            with self.assertRaises(ValueError):
                api.instrument_coverage([batch],guard=lambda:True,**args)

    def test_remote_pin_and_incomplete_read(self):
        receipt = dict(sha256="a"*64,records=2)
        with patch("app.backtesting.drive_parquet._receipt",return_value=receipt), \
             patch("app.backtesting.drive_parquet.read_drive_batches",return_value=[
                 self.batch([("A",555)])]) as read:
            with self.assertRaisesRegex(ValueError,"incomplete"):
                api.audit_drive_coverage(".",session=self.day,start="09:15",end="09:20",guard=lambda:True)
            self.assertEqual(read.call_args.kwargs["pins"], {self.day:"a"*64})


    def test_scanner_fields_reuse_same_verified_batches(self):
        batch = self.batch([("NSE:NSE:1",555),("NFO:NFO:2",555)])
        for i,kind in enumerate(("index","future")):
            row=json.loads(batch["payload_json"][i])
            row.update(token=str(i+1), underlying="NIFTY", instrument_type=kind,
                       ltp=100, received_at_wall_ns=batch["timestamp_ns"][i]+1)
            if kind=="future":
                row.update(expiry="2026-12-29",bid=99,ask=101,bid_qty=0,ask_qty=0,oi=0,volume=0)
            batch["payload_json"][i]=json.dumps(row)
        receipt=dict(sha256="a"*64,records=2)
        with patch("app.backtesting.drive_parquet._receipt",return_value=receipt), \
             patch("app.backtesting.drive_parquet.read_drive_batches",return_value=[batch]) as read:
            report=api.audit_drive_coverage(".",session=self.day,start="09:15",end="09:16",
                                            guard=lambda:True,include_fields=True)
            read.assert_called_once()
        fields=report["scanner_fields"]
        self.assertEqual(fields["indices"]["NIFTY"]["raw_core_status"],
                         "CORE_FIELDS_OBSERVED_EACH_MINUTE")
        self.assertFalse(fields["native_iv_receipts_verified"])
        self.assertFalse(fields["replay_qualified"])
