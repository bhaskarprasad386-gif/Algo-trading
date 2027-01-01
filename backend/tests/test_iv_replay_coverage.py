"""Minute coverage and resource telemetry synthetic regressions, never archive replay."""
from datetime import date
from pathlib import Path
from types import SimpleNamespace
import sqlite3
import tempfile
import unittest

from app.backtesting import iv_full_day as full
from app.backtesting import iv_replay_coverage as coverage
from app.backtesting import iv_replay_isolation as isolation
from app.backtesting import iv_replay_job as jobs

DAY=date(2000,1,3)
START=full.bounds(DAY)[0]
NS=full.NS


def option_rows(now,iv_stamp=None,sample_source=None):
    return [{"strike":100.,"option_type":side,"token":side,"iv":10.,
             "iv_input":"BROKER_NATIVE","source_timestamp_ns":sample_source if sample_source is not None else now,
             "iv_timestamp_ns":iv_stamp if iv_stamp is not None else now,
             "sampled_at_ns":now,"oi":100,"volume":100,"ltp":5.,"bid":4.,"ask":5.}
            for side in ("CE","PE")]


class CoverageTests(unittest.TestCase):
    def test_carried_evidence_does_not_fill_source_minutes(self):
        d=coverage.MinuteEvidence(START,26)
        d.source("spot",START,START)
        d.source("future",START,START)
        for minute in range(375):
            now=START+minute*60*NS
            d.frame(now,option_rows(now,iv_stamp=START),START,START)
        result=d.report()
        self.assertEqual(result["covered_minutes"]["sample"],375)
        self.assertEqual(result["covered_minutes"]["causal_spot"],375)
        self.assertEqual(result["covered_minutes"]["causal_future"],375)
        self.assertEqual(result["covered_minutes"]["spot_source"],1)
        self.assertEqual(result["covered_minutes"]["future_source"],1)
        self.assertEqual(result["covered_minutes"]["joint_same_minute"],1)
        self.assertEqual(result["missing_minute_ranges"]["joint_same_minute"],[[1,375]])
        self.assertEqual(result["counts"]["frames_with_carried_spot"],374)
        self.assertEqual(result["counts"]["frames_with_carried_future"],374)
        self.assertFalse(result["signal_freshness_rule_added"])

    def test_one_sided_iv_no_pair_and_future_not_causal(self):
        d=coverage.MinuteEvidence(START,26)
        rows=option_rows(START); rows[1]["iv_input"]=None
        d.frame(START,rows,START+NS,START+NS)
        r=d.report()
        self.assertEqual(r["covered_minutes"]["native_pair"],0)
        self.assertEqual(r["covered_minutes"]["causal_spot"],0)
        self.assertEqual(r["covered_minutes"]["causal_future"],0)

    def test_invalid_and_late_receives_not_conflated(self):
        d=coverage.MinuteEvidence(START,26)
        d.source("spot",START,START+61*NS)
        d.source("spot",START+5*NS,START+62*NS)
        d.source("spot",START+2*NS,START+63*NS)
        d.source("spot",None,None,valid=False)
        x=d.report()
        self.assertEqual(x["covered_minutes"]["spot_source"],1)
        self.assertEqual(x["missing_minute_ranges"]["spot_receive"],[[0,1],[2,375]])
        self.assertEqual(x["counts"]["spot_source_regressions"],1)
        self.assertEqual(x["counts"]["spot_invalid_rows"],1)

    def test_receipt_reference_present_not_verified(self):
        d=coverage.MinuteEvidence(START,26)
        d.receipt_column=True
        row=option_rows(START)[0]
        d.option_row(row,"a"*64,native=True)
        d.option_row(row,"bad",native=True)
        d.option_row(row,None,native=True)
        x=d.report()
        self.assertEqual(x["counts"]["native_with_receipt_reference"],1)
        self.assertEqual(x["counts"]["native_invalid_receipt_reference"],1)
        self.assertEqual(x["counts"]["native_without_receipt_reference"],1)
        self.assertFalse(x["native_receipt_contents_verified"])

    def test_worst_case_missing_ranges_and_ledger_size(self):
        # Alternating observed and absent minute ranges are the worst case
        # for range compression. A cached preflight must fit its fixed bound.
        d={}
        for symbol in full.SYMBOLS:
            q=coverage.MinuteEvidence(START,full.LIMITS[symbol])
            for values in q.matrix.values():
                for i in range(0,375,2): values[i]=50000
            d[symbol]=q.report()
        self.assertEqual(len(d["NIFTY"]["missing_minute_ranges"]["sample"]),187)
        payload={"coverage":d,"plan":{"code_sha":"a"*40}}
        self.assertLess(len(jobs.canonical({"payload":payload,"sha256":jobs.digest(payload)})),jobs.MAX_LEDGER)

    def test_saved_rows_gate_reports_carried_data_but_keeps_frame_inputs(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/"iv.sqlite"
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE iv_option_observations ("+",".join(full.OPTION_COLUMNS)+",native_iv_capture_digest)")
                db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
                db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("NIFTY",START,START,100.))
                for i in range(3):
                    now=START+i*60*NS
                    for side in ("CE","PE"):
                        row=(side,"NIFTY","2000-01-06",100.,side,now,now,START,100.,
                             10.,"ANGEL_ONE",START,4.,5.,5.,100,START,100+i,"WS_QUOTE","a"*64)
                        db.execute("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in row)+")",row)
            audit=full.new_audit(("NIFTY",))
            with full.database(path) as db:
                frames=list(full.frames(db,DAY,("NIFTY",),audit))
            self.assertEqual(frames[2]["spot"]["timestamp_ns"],START)
            self.assertEqual(frames[2]["live_samples"][0]["iv"],10.)
            # Receipt column is evidence only; production OptionObservation
            # contract must not be expanded by the offline adapter.
            self.assertNotIn("native_iv_capture_digest",frames[2]["live_samples"][0])
            result=full.coverage(audit)["indices"]["NIFTY"]["data_quality"]
            self.assertEqual(result["covered_minutes"]["native_pair"],3)
            self.assertEqual(result["covered_minutes"]["same_minute_native_pair"],1)
            self.assertEqual(result["counts"]["native_with_receipt_reference"],6)
            self.assertTrue(any("recorded spot source" in e for e in full.coverage_errors(audit,require_futures=True)))


class ResourceMeasurements(unittest.TestCase):
    def sample(self):
        return {"monotonic_ns":1,"cpu":{"usage_usec":2},"memory_events":{"oom":0,"oom_kill":0,"max":0},
                "device_io":{"rbytes":100,"wbytes":20},"memory_peak_bytes":1000,
                "memory_current_bytes":900,"process_peak_rss_bytes":800}

    def test_resource_deltas_not_live_certification(self):
        before=self.sample(); after=self.sample()
        after["monotonic_ns"]+=2*NS
        after["cpu"]["usage_usec"]+=200
        after["device_io"]["rbytes"]+=40
        r=isolation.worker_measurement(before,after)
        self.assertEqual(r["wall_seconds"],2)
        self.assertEqual(r["cpu_delta"]["usage_usec"],200)
        self.assertEqual(r["io_delta"]["rbytes"],40)
        self.assertFalse(r["live_feed_continuity_certified"])

    def test_oom_or_counter_regression_refuses_result(self):
        for key,value in (("oom",1),("max",-1)):
            before=self.sample(); after=self.sample(); after["memory_events"][key]=value
            with self.subTest(key=key),self.assertRaises(ValueError): isolation.worker_measurement(before,after)
