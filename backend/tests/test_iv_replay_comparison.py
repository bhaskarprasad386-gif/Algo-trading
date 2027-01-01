"""Offline synthetic result comparisons; no evaluator/archive/live service."""
from copy import deepcopy
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import random
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from app.backtesting import iv_replay_comparison as cmp
from app.backtesting import iv_replay_job as j
from app.backtesting import iv_full_day as full
from app.backtesting import iv_session_analysis as moves

DAY=date(2000,1,3)
START,END=full.bounds(DAY)
NS=cmp.NS
PREFIX={"frames":3,"sha256":"c"*64}


def alert(sec,ident,side="BULLISH",strike=100.,symbol="NIFTY",strategy="IV_VOLUME_MOMENTUM"):
    decision=START+sec*NS
    return {"event_id":ident,"underlying":symbol,"strategy":strategy,"direction":side,
            "expiry":"2000-01-06" if symbol=="NIFTY" else "2000-01-27","strike":strike,
            "decision_ns":decision,"observed_at_ns":decision,
            "outcome":{"reference_spot":100.,"reference_source_ns":decision,
                       "horizons":{str(h):{"status":"OBSERVED","endpoint_ns":decision+h*NS,
                           "directional_bps":10.,"mfe_bps":20.,"mae_bps":3.} for h in cmp.HORIZONS}}}


def plan(code="a",label="baseline",barrier=None):
    return {"contract":j.CONTRACT,"code_sha":code*40,"runtime":{"python":"synthetic-python",
              "installed_packages_sha256":"f"*64},"session_date":DAY.isoformat(),
            "input_mode":"RECONSTRUCTED_SAMPLER_ROWS","inputs":{"synthetic.sqlite":"d"*64},
            "ordered_input_names":["synthetic.sqlite"],"symbols":["NIFTY"],"allow_partial":True,
            "move_bps":barrier,"job_label":label,"require_native_receipts":False}


def compact(rows,code="a",label="baseline",barrier=None):
    p=plan(code,label,barrier)
    inventory=None
    if barrier is not None:
        tape={"NIFTY":[(START+i*NS,100. if i<650 else 101.) for i in range(1200)]}
        inventory=moves.move_inventory(tape,rows,start=START,end=START+1200*NS,symbols=("NIFTY",),barrier_bps=barrier)
        inventory["spot_scope"]="RECORDED_IV_SPOT_OBSERVATIONS"
    return {"plan":p,"job_id":j.digest(p),"prefix":deepcopy(PREFIX),"pins":{"manifest_sha256":"e"*64},
            "semantic_contract":"iv-semantic-projection-v3","coverage_digest":"a"*64,
            "coverage_errors":["synthetic partial"],"status":"PARTIAL_REPLAY","alerts":rows,
            "candidates":{},"inventory":inventory,"offline_evaluation_timing":{"evaluation_wall_ms_p95":1.}}


def signature_score(a,b,pairs):
    shifts=[abs(a[i]["decision_ns"]-b[k]["decision_ns"]) for i,k in pairs]
    return len(shifts),sum(v==0 for v in shifts),-sum(shifts)


class MatchingTests(unittest.TestCase):
    def test_max_cardinality_before_exact_clock_priority(self):
        a=[alert(0,"a0"),alert(4,"a1")]
        b=[alert(4,"b0"),alert(8,"b1")]
        pairs,removed,added,_=cmp.match_alerts(a,b,4)
        self.assertEqual(pairs,[(0,0),(1,1)])
        self.assertEqual((removed,added),([],[]))

    def test_exact_contract_direction_strategy_and_strike_never_crossmatched(self):
        a=[alert(100,"a"),alert(100,"b",side="BEARISH"),alert(100,"c",strike=150.),
           alert(100,"d",symbol="BANKNIFTY"),alert(100,"e",strategy="OI_WALL_REJECTION")]
        b=[alert(100,"only")]
        pairs,removed,added,_=cmp.match_alerts(a,b,10)
        self.assertEqual(pairs,[(0,0)])
        self.assertEqual(removed,[1,2,3,4]);self.assertEqual(added,[])

    def test_sparse_chain_matches_exhaustive_objective(self):
        rng=random.Random(13)
        for _ in range(100):
            a=[alert(t,"a"+str(i)) for i,t in enumerate(sorted(rng.sample(range(15),5)))]
            b=[alert(t,"b"+str(i)) for i,t in enumerate(sorted(rng.sample(range(15),5)))]
            tolerance=rng.randrange(0,5)
            def brute(i,k):
                if i==len(a) or k==len(b): return (0,0,0)
                options=[brute(i+1,k),brute(i,k+1)]
                d=abs(a[i]["decision_ns"]-b[k]["decision_ns"])
                if d<=tolerance*NS:
                    n,e,c=brute(i+1,k+1);options.append((n+1,e+int(d==0),c-d))
                return max(options)
            pairs,*_=cmp.match_alerts(a,b,tolerance)
            self.assertEqual(signature_score(a,b,pairs),brute(0,0))
            self.assertEqual(pairs,cmp.match_alerts(a,b,tolerance)[0])

    def test_matching_bound_fails_closed(self):
        a=[alert(i,"a"+str(i)) for i in range(3)]
        b=[alert(i,"b"+str(i)) for i in range(3)]
        with patch.object(cmp,"MAX_EDGES",2),self.assertRaisesRegex(ValueError,"edge budget"):
            cmp.match_alerts(a,b,10)


class ComparisonTests(unittest.TestCase):
    def run_comparison(self,a,b,*,tolerance=60):
        return cmp.compare(a,b,tolerance_seconds=tolerance)

    def test_lost_new_shifted_and_common_observed_denominator(self):
        a=compact([alert(100,"old"),alert(400,"lost",strike=150.)])
        b=compact([alert(110,"new"),alert(800,"added",strike=200.)],"b","candidate")
        b["alerts"][0]["outcome"]["horizons"]["300"]={"status":"CENSORED","reason":"OBSERVATION_GAP"}
        r=self.run_comparison(a,b)
        c=r["alerts"]["counts"]
        self.assertEqual((c["matched"],c["later"],c["baseline_only"],c["candidate_only"]),(1,1,1,1))
        h=r["alerts"]["paired_horizon_outcomes"]["300"]
        self.assertEqual(h["common_observed"],0)
        self.assertEqual(h["baseline_only_observed"],1)
        self.assertIsNone(h["median_directional_delta_bps"])
        self.assertIsNone(r["observed_regression_review_findings"]["lost_prior_crossing_windows"])
        self.assertFalse(r["production_certified"])

    def test_random_ids_do_not_break_exact_matching_but_outcome_discrepancy_blocks(self):
        a=compact([alert(100,"old")]); b=compact([alert(100,"new")],"b","candidate")
        self.assertEqual(self.run_comparison(a,b)["alerts"]["counts"]["unchanged_clock"],1)
        b["alerts"][0]["outcome"]["horizons"]["300"]["directional_bps"]=11.
        with self.assertRaisesRegex(ValueError,"independent outcome discrepancy"):
            self.run_comparison(a,b)

    def test_input_runtime_frame_coverage_mismatch_never_compared(self):
        for field in ("inputs","runtime","move_bps","symbols"):
            a=compact([]);b=compact([],"b","candidate")
            b["plan"][field]=50 if field=="move_bps" else None
            with self.assertRaisesRegex(ValueError,"incompatible replay plans"):
                self.run_comparison(a,b)
        a=compact([]);b=compact([],"b","candidate")
        b["prefix"]["sha256"]="1"*64
        with self.assertRaisesRegex(ValueError,"EVALUATOR_FRAME_DIVERGENCE"):
            self.run_comparison(a,b)
        b["prefix"]=a["prefix"];b["coverage_digest"]="2"*64
        with self.assertRaisesRegex(ValueError,"coverage"):
            self.run_comparison(a,b)

    def test_prior_crossing_loss_and_lead_bands(self):
        a=compact([alert(100,"early")],barrier=50)
        b=compact([alert(700,"late")],"b","candidate",barrier=50)
        r=self.run_comparison(a,b)
        change=r["crossing_transitions"]["indices"]["NIFTY"]["300"]["changes"][0]
        self.assertEqual(change["baseline"]["lead_seconds"],550)
        self.assertEqual(change["candidate"]["lead_seconds"],-50)
        self.assertEqual(change["candidate_minus_baseline_lead_seconds"],-600)
        self.assertGreater(r["crossing_transitions"]["counts"]["lost_prior_crossings"],0)
        b["inventory"]["indices"]["NIFTY"]["300"]["moves"][0]["crossing_spot"]+=1
        with self.assertRaisesRegex(ValueError,"crossing source evidence"):
            self.run_comparison(a,b)

    def test_candidate_transition_requires_exact_frame_and_identity(self):
        a=compact([]);b=compact([],"b","candidate")
        key=("NIFTY","IV_VOLUME_MOMENTUM","BULLISH","2000-01-06",100.,"CE",START)
        a["candidates"]={key:{"candidate_id":1,"decision":"STORE_REJECTED","reason":"COOLDOWN"}}
        b["candidates"]={key:{"candidate_id":9,"decision":"PUBLICATION_BLOCKED","reason":"FUTURES_CONFLICT"}}
        r=self.run_comparison(a,b)["candidate_transitions"]
        self.assertEqual(r["disposition_transitions"],{"STORE_REJECTED->PUBLICATION_BLOCKED":1})
        self.assertEqual(r["reason_changed_count"],1)
        b["candidates"]=None
        self.assertTrue(self.run_comparison(a,b)["candidate_transitions"]["status"].startswith("UNAVAILABLE"))

    def test_per_group_regression_cannot_be_hidden_by_aggregate_median(self):
        a=compact([alert(100,"a"),alert(200,"b",strategy="OI_WALL_REJECTION")])
        b=compact([alert(110,"a2"),alert(210,"b2",strategy="OI_WALL_REJECTION")],"b","candidate")
        for h in ("300","600"):
            b["alerts"][0]["outcome"]["horizons"][h]["directional_bps"]=20.
            b["alerts"][1]["outcome"]["horizons"][h]["directional_bps"]=0.
        r=self.run_comparison(a,b)
        self.assertEqual(r["alerts"]["paired_horizon_outcomes"]["300"]["median_directional_delta_bps"],0)
        self.assertEqual(r["alerts"]["paired_outcomes_by_index_strategy_direction"]
                         ["NIFTY:OI_WALL_REJECTION:BULLISH"]["300"]["median_directional_delta_bps"],-10)
        policy={"contract":"iv-comparison-review-policy-v1",**{k:None for k in cmp.POLICY_FIELDS}}
        policy["max_paired_median_directional_drop_bps"]=5
        self.assertEqual(cmp.review_policy(r,policy)["status"],"COMPARISON_LIMIT_VIOLATION")

    def test_optional_explicit_policy_no_unknown_zero_or_gate_override(self):
        a=compact([alert(100,"a")]);b=compact([],"b","candidate")
        result=self.run_comparison(a,b)
        policy={"contract":"iv-comparison-review-policy-v1",**{k:None for k in cmp.POLICY_FIELDS}}
        with self.assertRaisesRegex(ValueError,"no enabled"):
            cmp.review_policy(result,policy)
        policy["max_baseline_only_alerts"]=0
        self.assertEqual(cmp.review_policy(result,policy)["status"],"COMPARISON_LIMIT_VIOLATION")
        policy["max_baseline_only_alerts"]=1
        policy["max_lost_prior_crossing_windows"]=0
        self.assertEqual(cmp.review_policy(result,policy)["status"],"INSUFFICIENT_EVIDENCE")
        policy["max_lost_prior_crossing_windows"]=None
        review=cmp.review_policy(result,policy)
        self.assertEqual(review["status"],"WITHIN_EXPLICIT_RESEARCH_LIMITS")
        self.assertFalse(review["automatic_deployment_authorized"])


def sealed_fixture(root,*,revision="a",label="baseline",sec=100,event_id=None):
    p=plan(revision,label)
    row=alert(sec,"synthetic-alert-"+revision if event_id is None else event_id)
    saved={**{k:row[k] for k in cmp.MATCH_FIELDS},"id":row["event_id"],
           "observed_at_ns":row["observed_at_ns"],"decision_ns":row["decision_ns"],"spot":100.}
    elapsed={"event_id":saved["id"],"underlying":"NIFTY","strategy":saved["strategy"],
             "direction":saved["direction"],"decision_ns":saved["decision_ns"],"reference_spot":100.,
             "reference_source_ns":saved["decision_ns"],"horizons_seconds":{str(h):{
             "status":"OBSERVED","endpoint_ns":saved["decision_ns"]+h*NS,"move_points":0.1,
             "mfe_points":0.2,"mae_points":0.03} for h in cmp.HORIZONS}}
    # Older v2 result compatibility, before the candidate-intelligence contract.
    with j.ReplayJob(root,p,resume=False).acquired() as job:
        job.begin_attempt()
        list(job.track([{"synthetic_frame":i} for i in range(3)]))
        report={"session_date":p["session_date"],"input_mode":p["input_mode"],"status":"PARTIAL_REPLAY",
                "runtime_parity":False,"coverage":{"synthetic":True},"coverage_errors":["synthetic partial"],
                "native_receipt_verification":{"status":"UNVERIFIED_NO_BUNDLE"},"signals":[saved],
                "elapsed_outcomes":[elapsed],"evaluation":{"contract":"iv-alert-decision-replay-v1",
                "performance":{"frames":3,"evaluation_wall_ms_p95":1.},"events":[saved],
                "telegram_sent":0,"private_outbox_rows":1},
                "code_sha":p["code_sha"],"inputs":p["inputs"],"run_id":job.id,"telegram_sent":0,
                "live_orders":0,"automatic_execution":False,"live_accuracy_certified":False,
                "replay_job":{"job_id":job.id,"attempt":job.state["attempt"],"evaluated_input_prefix":job.state["prefix"],
                              "scanner_state_restored":False}}
        report["reproducibility"]={**j.semantic_signature(report),"contract":"iv-semantic-projection-v2"}
        result=job.publish(report,full.write_result_files)
        state=job.directory/"state.json"
    return result,state,sha256((result/"manifest.json").read_bytes()).hexdigest(),sha256(state.read_bytes()).hexdigest()


class SealedTests(unittest.TestCase):
    def test_existing_sealed_job_verifies_and_compares(self):
        with TemporaryDirectory() as temp:
            root=Path(temp)
            a=sealed_fixture(root);b=sealed_fixture(root,revision="b",label="candidate",sec=110)
            def load(row):
                result,state,mp,sp=row
                return cmp.load_completed(result,state,manifest_pin=mp,state_pin=sp)
            aa,bb=load(a),load(b)
            report=cmp.compare(aa,bb,tolerance_seconds=60)
            self.assertEqual(report["alerts"]["counts"]["later"],1)
            self.assertEqual(report["candidate_transitions"]["status"],"UNAVAILABLE_BOTH_INTELLIGENCE_V3_REQUIRED")
            # Exact CSV bytes are required even though comparison takes values from report.json.
            (b[0]/"signals.csv").write_text("tampered")
            with self.assertRaisesRegex(ValueError,"CSV integrity"):
                load(b)

    def test_production_integer_event_id_and_type_safety(self):
        with TemporaryDirectory() as temp:
            a=sealed_fixture(Path(temp),event_id=1)
            b=sealed_fixture(Path(temp),revision="b",label="candidate",event_id=11)
            def load(row):
                result,state,mp,sp=row
                return cmp.load_completed(result,state,manifest_pin=mp,state_pin=sp)
            result=cmp.compare(load(a),load(b),tolerance_seconds=0)
            self.assertEqual(result["alerts"]["counts"]["unchanged_clock"],1)
            self.assertEqual(result["alerts"]["matched"][0]["baseline"]["event_id"],1)
            self.assertEqual(result["alerts"]["matched"][0]["candidate"]["event_id"],11)
        for invalid in (True,False,0,-1,2**63,1.0,None,""):
            self.assertFalse(cmp.valid_event_id(invalid))
        with self.assertRaisesRegex(ValueError,"invalid accepted outcome event ID"):
            cmp._observed({"elapsed_outcomes":[{"event_id":True}]},{1:{}})
        with self.assertRaisesRegex(ValueError,"invalid crossing event ID"):
            cmp._crossing_match({"matching_status":"BEFORE_CROSSING","matched_event_id":True,
                "decision_ns":START,"lead_seconds_to_crossing":1,"earliest_prior_lead_seconds":1},{1:{}})

    def test_state_and_report_tampering_fail_pins(self):
        with TemporaryDirectory() as temp:
            result,state,mp,sp=sealed_fixture(Path(temp))
            with self.assertRaisesRegex(ValueError,"SHA256 mismatch"):
                cmp.load_completed(result,state,manifest_pin=mp,state_pin="0"*64)
            (result/"report.json").write_text("{}")
            with self.assertRaisesRegex(ValueError,"SHA256 mismatch"):
                cmp.load_completed(result,state,manifest_pin=mp,state_pin=sp)

    def test_incomplete_or_symlinked_result_refused(self):
        with TemporaryDirectory() as temp:
            root=Path(temp); result,state,mp,sp=sealed_fixture(root)
            link=root/"linked";link.symlink_to(result,target_is_directory=True)
            with self.assertRaisesRegex(ValueError,"unsafe"):
                cmp.load_completed(link,state,manifest_pin=mp,state_pin=sp)
            payload=j.read_record(state);payload["phase"]="STAGING";j.write_record(state,payload)
            sp=sha256(state.read_bytes()).hexdigest()
            with self.assertRaisesRegex(ValueError,"not complete"):
                cmp.load_completed(result,state,manifest_pin=mp,state_pin=sp)


if __name__=="__main__":
    unittest.main()
