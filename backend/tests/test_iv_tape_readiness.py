"""Synthetic sealed inputs only; no real historical replay or scanner imports."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from app.backtesting import iv_full_day as full
from app.backtesting import iv_archive_readiness as archive
from app.backtesting.iv_tape_codec import POLICY, REQUIRED_OPTION_FIELDS, OPTION_DEFAULTS, decode_frame
from app.backtesting.iv_tape_readiness import decode_tape_frame

DAY=date(2000,1,3)
START=full.bounds(DAY)[0]
NS=full.NS


def frame(symbol="NIFTY",now=START,*,flow=True):
    expiry="2000-01-06" if symbol=="NIFTY" else "2000-01-27"
    return {"underlying":symbol,"expiry":expiry,"now_ns":now,"status":"LIVE",
            "spot":{"price":100.,"timestamp_ns":now},"live_samples":[
                {"token":symbol+side,"underlying":symbol,"expiry":expiry,"strike":100.,"option_type":side,
                 "source_timestamp_ns":now,"sampled_at_ns":now,"spot_timestamp_ns":now,"spot_price":100.,
                 "iv":10.,"iv_input":"BROKER_NATIVE","iv_source":"ANGEL_ONE","iv_timestamp_ns":now,
                 "bid":4.,"ask":5.,"ltp":5.,"oi":100,"oi_timestamp_ns":now,"volume":100}
                for side in ("CE","PE")],
            "evaluation_policy":dict(zip(("strike_step","max_consolidation_points","wall_tolerance_points","spot_sync_tolerance_points"),POLICY[symbol])),
            "futures_context":{"mode":"SHADOW_ONLY","signals_allowed":False,"status":"FUTURES_OI_UNAVAILABLE",
                "positioning":None,"basis_change_points":None,"underlying":symbol,"session_date":DAY.isoformat(),
                "future_token":"99","future_expiry":"2000-01-27",
                "market_flow":{"status":"OBSERVED","source_timestamp_ns":now,"decision_points":[
                    {"source_timestamp_ns":now,"observed_at_ns":now,"price":101.,"oi":None,"volume":100,
                     "bid":100.,"ask":102.,"bid_qty":10,"ask_qty":5,"spot_timestamp_ns":now,"spot_price":100.}]}}
                    if flow else None}


class TapeReadinessTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.tape=self.root/(DAY.isoformat()+"-"+"a"*32+".jsonl")
        self.seal=Path(str(self.tape)+".seal.json")

    def write(self,frames,**seal_overrides):
        raw=b"".join(json.dumps(f,sort_keys=True,separators=(",",":")).encode()+b"\n" for f in frames)
        self.tape.write_bytes(raw)
        self.seal.write_text(json.dumps({"contract":"iv-isolated-evaluator-tape-v1","session_date":DAY.isoformat(),
            "generation":"a"*32,"sealed":True,"training_ready":False,"complete_session_certified":False,
            "runtime_parity":False,"offered":len(frames),"written":len(frames),"missing":0,"sequence_gaps":0,
            "bytes":len(raw),"sha256":sha256(raw).hexdigest(),"lossless_offered_prefix":True,**seal_overrides}))

    def catalog(self,*,deep=True,with_seal=True):
        files=[(self.tape,"SEALED_TAPE")]
        if with_seal: files.append((self.seal,"TAPE_SEAL"))
        raw=json.dumps({"contract":"iv-archive-readiness-manifest-v1","sets":[],"files":[
            {"name":p.name,"kind":k,"sha256":sha256(p.read_bytes()).hexdigest()} for p,k in files]}).encode()
        (self.root/"manifest.json").write_bytes(raw)
        with patch("socket.socket",side_effect=AssertionError("network forbidden")):
            return archive.catalog(str(self.root),"manifest.json",sha256(raw).hexdigest(),deep_coverage=deep)

    def test_full_day_two_indices_only_offered_prefix(self):
        self.write([frame(s,START+i*60*NS) for i in range(375) for s in full.SYMBOLS])
        before=self.tape.read_bytes(),self.seal.read_bytes()
        r=self.catalog()
        d=r["files"][self.tape.name]["deep_tape_readiness"]
        self.assertEqual(d["seal_evidence"]["frames"],750)
        for s in full.SYMBOLS:
            self.assertEqual(d["indices"][s]["status"],"OBSERVED_FULL_MINUTE_OFFERED_COVERAGE")
            self.assertEqual(d["indices"][s]["diagnostics"]["flow_latest_oi_frames"],0)
            self.assertEqual(d["indices"][s]["diagnostics"]["flow_latest_volume_frames"],375)
        self.assertFalse(d["runtime_parity"])
        self.assertFalse(d["native_receipt_contents_verified"])
        self.assertIsNone(r["selected_replay_date"])
        self.assertEqual(before,(self.tape.read_bytes(),self.seal.read_bytes()))

    def test_preflight_no_evaluator_import(self):
        self.write([frame()])
        args=SimpleNamespace(session=DAY,execute=False)
        with patch("socket.socket",side_effect=AssertionError("network")):
            report=full.run_tape(args,self.tape,full.SYMBOLS)
        self.assertEqual(report["status"],"PREFLIGHT_ONLY")
        self.assertEqual(report["signals"],[])
        self.assertTrue(report["coverage_errors"])

    def test_worker_partial_missing_index_blocks_before_evaluator(self):
        self.write([frame()])
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=True)
        result=full.run_tape(args,self.tape,full.SYMBOLS)
        self.assertEqual(result["execution_readiness"]["status"],"BLOCKED")
        self.assertIn("BANKNIFTY: no causal spot and native CE/PE pair in a LIVE offered frame",
                      result["execution_readiness"]["fatal_input_blockers"])
        args.execute=True
        with self.assertRaisesRegex(ValueError,"BANKNIFTY: no causal spot"):
            full.run_tape(args,self.tape,full.SYMBOLS)

    def test_tape_planner_worker_inconsistent_chronology_same_gate(self):
        first=frame(now=START+NS,flow=False)
        second=frame(now=START+2*NS,flow=False)
        second["spot"]["timestamp_ns"]=START
        self.write([first,second])
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=True)
        r=full.run_tape(args,self.tape,("NIFTY",))
        d=self.catalog()["files"][self.tape.name]["deep_tape_readiness"]["indices"]["NIFTY"]["diagnostics"]
        self.assertEqual(r["coverage"]["diagnostics"]["NIFTY"]["regressed_spot_frames"],1)
        self.assertEqual(r["coverage"]["diagnostics"]["NIFTY"]["regressed_spot_frames"],d["regressed_spot_frames"])
        args.execute=True
        with self.assertRaisesRegex(ValueError,"inconsistent offered tape regressed_spot_frames"):
            full.run_tape(args,self.tape,("NIFTY",))

    def test_valid_partial_tape_coverage_digest_mismatch_blocks(self):
        self.write([frame()])
        args=SimpleNamespace(session=DAY,execute=False,allow_partial=True)
        r=full.run_tape(args,self.tape,("NIFTY",))
        self.assertEqual(r["execution_readiness"]["status"],"ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION")
        args.execute=True
        args.approved_coverage_sha256="0"*64
        with self.assertRaisesRegex(ValueError,"actual worker coverage differs"):
            full.run_tape(args,self.tape,("NIFTY",))

    def test_missing_pin_no_seal_read(self):
        self.write([frame()])
        r=self.catalog(with_seal=False)
        self.assertEqual(r["files"][self.tape.name]["status"],"BLOCKED_MISSING_PINNED_TAPE_SEAL")

    def test_tampered_digest_lossy_and_sequence_regression(self):
        self.write([frame()],sha256="0"*64)
        with self.assertRaisesRegex(ValueError,"digest"):
            self.catalog()
        self.write([frame()],offered=2,missing=1,lossless_offered_prefix=False)
        with self.assertRaisesRegex(ValueError,"lossy"):
            self.catalog()
        self.write([frame(),frame()])
        with self.assertRaisesRegex(ValueError,"order regression"):
            self.catalog()

    def test_future_flow_and_captured_policy_rejected(self):
        f=frame()
        f["futures_context"]["market_flow"]["decision_points"][0]["observed_at_ns"]=START+NS
        self.write([f])
        with self.assertRaisesRegex(ValueError,"flow point"):
            self.catalog()
        f=frame()
        f["evaluation_policy"]["strike_step"]=999
        self.write([f])
        with self.assertRaisesRegex(ValueError,"evaluation policy"):
            self.catalog()

    def test_future_iv_and_wrong_context_authority_rejected(self):
        f=frame(); f["live_samples"][0]["iv_timestamp_ns"]=START+NS
        with self.assertRaisesRegex(ValueError,"IV capture"):
            decode_tape_frame(f)
        f=frame(); f["futures_context"]["signals_allowed"]=True
        with self.assertRaisesRegex(ValueError,"futures context"):
            decode_tape_frame(f)

    def test_partial_carried_inputs_do_not_certify_full_coverage(self):
        first=frame()
        second=frame(now=START+60*NS,flow=False)
        second["spot"]=first["spot"]
        second["live_samples"]=first["live_samples"]
        self.write([first,second])
        d=self.catalog()["files"][self.tape.name]["deep_tape_readiness"]["indices"]["NIFTY"]
        self.assertEqual(d["status"],"PARTIAL_OR_INCONSISTENT_OFFERED_COVERAGE")
        self.assertEqual(d["data_quality"]["covered_minutes"]["same_minute_native_pair"],1)


# Runs under the real backend pytest environment, which has the production
# dataclass dependencies. Not needed for the stdlib-only synthetic catalog.
def test_offline_option_schema_matches_production_constructor():
    from dataclasses import fields, MISSING
    from app.scanner.iv_skew_flip.alerts.models import OptionObservation
    from app.scanner.iv_skew_flip.alerts.replay import _decode
    required={f.name for f in fields(OptionObservation) if f.default is MISSING and f.default_factory is MISSING}
    defaults={f.name:f.default for f in fields(OptionObservation) if f.default is not MISSING}
    assert required==REQUIRED_OPTION_FIELDS and defaults==OPTION_DEFAULTS
    original=frame()
    a=decode_frame(original)
    b=_decode(original)
    assert a[:5]==b[:5]
    assert [vars(r) for r in a[-1]]==[{f.name:getattr(r,f.name) for f in fields(r)} for r in b[-1]]
