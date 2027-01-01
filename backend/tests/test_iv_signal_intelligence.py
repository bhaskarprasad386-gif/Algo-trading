"""Synthetic full trace, decision reconciliation and post-decision spot audits."""
from collections import Counter
from copy import deepcopy
from datetime import date
from types import SimpleNamespace
import random
import unittest

from app.backtesting import iv_signal_intelligence as si
from app.backtesting import iv_session_analysis as session
from app.backtesting import iv_full_day as full
from app.backtesting import iv_replay_job as job

NS=si.NS
START=full.bounds(date(2000,1,3))[0]
END=START+1200*NS
EXPIRY="2000-01-06"


def candidate(cid,sec,decision,side="BULLISH",strategy="IV_VOLUME_MOMENTUM",strike=100,event_id=None):
    return {"candidate_id":cid,"underlying":"NIFTY","expiry":EXPIRY,
            "strategy":strategy,"direction":side,"strike":strike,"option_type":"CE" if side=="BULLISH" else "PE",
            "decision_ns":START+sec*NS,"reference_spot":100.,"reference_source_ns":START+sec*NS,
            "decision":decision,"decision_reason":None if decision=="ACCEPTED" else
                {"STORE_REJECTED":"COOLDOWN","RANKED_OUT":"NOT_SELECTED_FOR_PUBLICATION",
                 "CONFLICT":"OPPOSING_QUALIFIED_PRESSURE","PUBLICATION_BLOCKED":"FUTURES_DIRECTION_CONFLICT"}[decision],
            "accepted_event_id":event_id,"features":{"volume_ratio":2.0}}


def fixture(rows,seconds=(0,100,500,650,800),symbol="NIFTY"):
    trace=si.DecisionTimeline()
    events=[]; refs=[]; states=Counter(); reasons=Counter(); rejects=Counter()
    for sec in sorted(set(seconds)|{(r["decision_ns"]-START)//NS for r in rows}):
        stamp=START+sec*NS
        own=[r for r in rows if r["decision_ns"]==stamp]
        accepted=[r for r in own if r["decision"]=="ACCEPTED"]
        blocked=not own and sec==0
        state="EARLY_ENTRY" if accepted else "CONFLICT" if any(r["decision"]=="CONFLICT" for r in own) else "WATCH"
        counts={} if blocked else {"IV_VOLUME_MOMENTUM":{"IV_BASELINE_UNAVAILABLE":2}}
        store=Counter(r["decision_reason"] for r in own if r["decision"]=="STORE_REJECTED")
        diag={"status":"BLOCKED","reason":"NO_LIVE_OPTION_SAMPLES"} if blocked else {
            "status":"EVALUATED","qualified_candidates":len(own),"publication_candidates":sum(r["decision"] in ("ACCEPTED","STORE_REJECTED","CONFLICT") for r in own),
            "store_rejections":dict(store)}
        result={"state":state,"reason_counts":counts,"evaluation_diagnostics":diag,
                "accepted_alerts":[{"accepted":True,"event_id":r["accepted_event_id"]} for r in accepted],
                "reasons":["NO_LIVE_OPTION_SAMPLES"] if blocked else []}
        if blocked:
            result["reason"]="NO_LIVE_OPTION_SAMPLES"
            reasons["ENGINE:NO_LIVE_OPTION_SAMPLES"]+=1
        else:
            reasons["IV_VOLUME_MOMENTUM:IV_BASELINE_UNAVAILABLE"]+=2
        for row in accepted:
            events.append({**{k:row[k] for k in ("underlying","strategy","direction","expiry","strike")},
                           "id":row["accepted_event_id"],"spot":100.,"observed_at_ns":stamp})
            refs.append({"event_id":row["accepted_event_id"],"underlying":symbol,"direction":row["direction"],
                         "strategy":row["strategy"],"decision_ns":stamp,"reference_spot":100.})
        states[state]+=1; rejects.update(store)
        trace.observe(underlying=symbol,expiry=EXPIRY,now_ns=stamp,sampler_status="LIVE",
                      spot=SimpleNamespace(timestamp_ns=stamp,price=100.),result=result)
    return trace,{"indices":{symbol:{"frames":len(trace.frames),"states":states,"reasons":reasons,
                        "store_rejections":rejects}},"performance":{"frames":len(trace.frames)},
                  "events":events,"elapsed_outcome_audit":{"events":refs},
                  "qualified_setup_research":{"population":"QUALIFIED_CANDIDATES_BEFORE_PUBLICATION",
                        "condition_failed_candidates_included":False,"rows":rows,
                        "decisions":dict(Counter(r["decision"] for r in rows))}}


def spots():
    return {"NIFTY":[(START+i*NS,101. if 650<=i<710 else 100.) for i in range(1200)],"BANKNIFTY":[]}


def intelligence(rows,*,barrier=50,tape=None,seconds=(0,100,500,650,800)):
    trace,evaluation=fixture(rows,seconds)
    tape=spots() if tape is None else tape
    inv=session.move_inventory(tape,evaluation["elapsed_outcome_audit"]["events"],start=START,end=END,
                               symbols=("NIFTY",),barrier_bps=barrier) if barrier is not None else None
    return si.build_intelligence(trace,evaluation,tape,inv,start=START,end=END,symbols=("NIFTY",),barrier_bps=barrier)


class SpotRangeTests(unittest.TestCase):
    def test_block_extrema_equivalent_to_exact_scan(self):
        rng=random.Random(11)
        values=[rng.uniform(80,120) for _ in range(513)]
        r=si.SpotRanges([(START+i*NS,v) for i,v in enumerate(values)])
        for _ in range(500):
            a=rng.randrange(len(values)); b=rng.randrange(a+1,len(values)+1)
            self.assertEqual(r.extrema(a,b),(min(values[a:b]),max(values[a:b])))

    def test_causal_gap_and_tail_censored(self):
        tape=[(START+i*NS,100.) for i in range(1200) if not 610<=i<=625]
        r=si.SpotRanges(tape)
        def outcome(sec,source=None,horizon=300):
            return r.outcome(decision=START+sec*NS,reference=100.,
                source=START+(sec if source is None else source)*NS,direction="BULLISH",
                horizon=horizon,start=START,end=END,barrier=50)
        self.assertEqual(outcome(500)["reason"],"OBSERVATION_GAP")
        self.assertEqual(outcome(100,source=101)["reason"],"REFERENCE_UNAVAILABLE")
        self.assertEqual(outcome(1000)["reason"],"SESSION_BOUNDARY")
        self.assertEqual(outcome(100)["status"],"OBSERVED")
        # A historical price at the decision timestamp is never a future observation.
        r=si.SpotRanges([(START+i*NS,102. if i==100 else 100.) for i in range(1200)])
        self.assertEqual(outcome(100)["mfe_bps"],0)

    def test_directional_retrace_is_observed_proxy_not_guarantee(self):
        r=si.SpotRanges(spots()["NIFTY"])
        bullish=r.outcome(decision=START+500*NS,reference=100.,source=START+500*NS,
                          direction="BULLISH",horizon=300,start=START,end=END,barrier=50)
        bearish=r.outcome(decision=START+500*NS,reference=100.,source=START+500*NS,
                          direction="BEARISH",horizon=300,start=START,end=END,barrier=50)
        self.assertTrue(bullish["favorable_barrier_retraced_to_nonpositive_endpoint"])
        self.assertEqual(bullish["endpoint_direction"],"FLAT")
        self.assertFalse(bearish["favorable_barrier_retraced_to_nonpositive_endpoint"])
        self.assertTrue(bearish["adverse_barrier_seen"])


class IntelligenceTests(unittest.TestCase):
    def test_accepted_rejected_linked_with_bounded_prior_lead(self):
        rows=[candidate(1,100,"STORE_REJECTED"),candidate(2,300,"ACCEPTED",event_id="alert"),
              candidate(3,500,"RANKED_OUT",strike=105),candidate(4,800,"CONFLICT",side="BEARISH")]
        data=intelligence(rows)
        c=data["accepted_signal_context"][0]
        self.assertEqual(c["prior_same_contract_candidate_id"],1)
        self.assertEqual(c["prior_same_contract_lead_seconds"],200)
        self.assertEqual(data["qualified_candidate_count"],4)
        self.assertEqual(len(data["qualified_candidate_outcomes"]),4)
        self.assertEqual(data["frame_timeline"]["frame_count"],6)
        self.assertLess(data["frame_timeline"]["pattern_count"],data["frame_timeline"]["frame_count"]+1)
        bullish=[x for x in data["crossing_attribution"]["indices"]["NIFTY"]["300"]["crossings"]
                 if x["direction"]=="BULLISH"][0]
        self.assertEqual(bullish["accepted_lead_seconds"],350)
        self.assertEqual(bullish["accepted_lead_band"],"5_TO_10_MINUTES")
        self.assertEqual(bullish["prior_dispositions"],{"STORE_REJECTED":1,"ACCEPTED":1,"RANKED_OUT":1})
        self.assertFalse(data["true_market_recall_certified"])

    def test_unmatched_crossing_distinguishes_unqualified_and_rejected(self):
        data=intelligence([candidate(1,500,"STORE_REJECTED")])
        entry=data["crossing_attribution"]["indices"]["NIFTY"]["300"]["crossings"][0]
        self.assertEqual(entry["attribution"],"PRIOR_QUALIFIED_NOT_ACCEPTED")
        self.assertEqual(entry["top_prior_candidate_rejections"],[{"reason":"STORE_REJECTED:COOLDOWN","occurrences":1}])
        data=intelligence([candidate(1,500,"CONFLICT",side="BEARISH")])
        entry=data["crossing_attribution"]["indices"]["NIFTY"]["300"]["crossings"][0]
        self.assertEqual(entry["attribution"],"NO_PRIOR_QUALIFIED_SAME_DIRECTION")
        self.assertGreater(entry["prior_offered_frames"],0)
        self.assertFalse(data["crossing_attribution"]["causal_reason_for_missing_market_signal_proven"])
        data=intelligence([],seconds=(650,800))
        entry=data["crossing_attribution"]["indices"]["NIFTY"]["300"]["crossings"][0]
        self.assertEqual(entry["attribution"],"NO_PRIOR_OFFERED_FRAME")

    def test_late_accepted_and_censored_window(self):
        data=intelligence([candidate(1,700,"ACCEPTED",event_id="late")])
        entry=data["crossing_attribution"]["indices"]["NIFTY"]["300"]["crossings"][0]
        self.assertEqual(entry["attribution"],"AT_OR_LATE_ACCEPTED")
        self.assertEqual(entry["accepted_lead_seconds"],-50)
        tape=spots(); tape["NIFTY"]=[(t,p) for t,p in tape["NIFTY"] if not START+620*NS<t<START+680*NS]
        data=intelligence([],tape=tape)
        window=data["crossing_attribution"]["indices"]["NIFTY"]["300"]
        self.assertGreater(window["independent_inventory_censored_windows"],0)
        self.assertEqual(window["crossings"],[])

    def test_no_barrier_does_not_invent_retracement_or_missed_signal(self):
        data=intelligence([candidate(1,500,"PUBLICATION_BLOCKED")],barrier=None)
        self.assertIsNone(data["crossing_attribution"])
        one=data["qualified_candidate_outcomes"][0]["horizons_seconds"]["300"]
        self.assertIsNone(one["favorable_barrier_seen"])
        group=next(iter(data["disposition_groups"].values()))
        self.assertIsNone(group["horizons_seconds"]["300"]["retrace_to_nonpositive"])

    def test_reconciliation_and_pattern_budget_fail_closed(self):
        trace,evaluation=fixture([candidate(1,300,"ACCEPTED",event_id="alert")])
        evaluation["indices"]["NIFTY"]["frames"]+=1
        with self.assertRaisesRegex(ValueError,"diagnostic reconciliation"):
            si.build_intelligence(trace,evaluation,spots(),None,start=START,end=END,
                                  symbols=("NIFTY",),barrier_bps=None)
        trace,evaluation=fixture([candidate(1,300,"ACCEPTED",event_id="alert")])
        evaluation["qualified_setup_research"]["rows"][0]["accepted_event_id"]="wrong"
        with self.assertRaisesRegex(ValueError,"does not match"):
            si.build_intelligence(trace,evaluation,spots(),None,start=START,end=END,
                                  symbols=("NIFTY",),barrier_bps=None)
        from unittest.mock import patch
        with patch.object(si,"MAX_PATTERN_BYTES",1),self.assertRaisesRegex(ValueError,"pattern budget"):
            fixture([])

    def test_full_session_two_index_trace_is_compact_and_independent(self):
        trace=si.DecisionTimeline()
        n=375*60
        result={"state":"WATCH","reason":"NO_LIVE_OPTION_SAMPLES","reasons":["NO_LIVE_OPTION_SAMPLES"],
                "reason_counts":{},"evaluation_diagnostics":{"status":"BLOCKED","reason":"NO_LIVE_OPTION_SAMPLES"},
                "accepted_alerts":[]}
        for second in range(n):
            for symbol,expiry in (("NIFTY","2000-01-06"),("BANKNIFTY","2000-01-27")):
                trace.observe(underlying=symbol,expiry=expiry,now_ns=START+second*NS,
                              sampler_status="LIVE",spot=None,result=result)
        evaluation={"indices":{s:{"frames":n,"states":{"WATCH":n},
                "reasons":{"ENGINE:NO_LIVE_OPTION_SAMPLES":n},"store_rejections":{}} for s in si.SYMBOLS},
                "performance":{"frames":2*n},"events":[],"elapsed_outcome_audit":{"events":[]},
                "qualified_setup_research":{"population":"QUALIFIED_CANDIDATES_BEFORE_PUBLICATION",
                    "condition_failed_candidates_included":False,"rows":[],"decisions":{}}}
        report=si.build_intelligence(trace,evaluation,{s:[] for s in si.SYMBOLS},None,
                    start=START,end=START+n*NS,symbols=si.SYMBOLS,barrier_bps=None)
        self.assertEqual(report["frame_timeline"]["frame_count"],45000)
        self.assertEqual(report["frame_timeline"]["pattern_count"],1)
        self.assertEqual(report["qualified_candidate_count"],0)
        with self.assertRaisesRegex(ValueError,"timeline"):
            trace.observe(underlying="NIFTY",expiry=EXPIRY,now_ns=START+(n-1)*NS,
                          sampler_status="LIVE",spot=None,result=result)

    def test_semantic_signature_stable_across_random_event_ids_and_binds_candidate_detail(self):
        def report(event_id):
            trace,evaluation=fixture([candidate(1,300,"ACCEPTED",event_id=event_id)])
            data=si.build_intelligence(trace,evaluation,spots(),None,start=START,end=END,
                                       symbols=("NIFTY",),barrier_bps=None)
            return {"session_date":"2000-01-03","status":"PARTIAL_REPLAY","input_mode":"SYNTHETIC",
                    "coverage":{},"coverage_errors":[],"signals":evaluation["events"],
                    "evaluation":evaluation,"signal_intelligence":data}
        a=report("random-a"); b=report("random-b")
        self.assertEqual(job.semantic_signature(a),job.semantic_signature(b))
        b["evaluation"]["qualified_setup_research"]["rows"][0]["features"]["volume_ratio"]=3
        self.assertNotEqual(job.semantic_signature(a),job.semantic_signature(b))

    def test_csv_context_link_applies_to_actual_accepted_event(self):
        trace,evaluation=fixture([candidate(1,300,"ACCEPTED",event_id="alert")])
        data=si.build_intelligence(trace,evaluation,spots(),None,start=START,end=END,
                                  symbols=("NIFTY",),barrier_bps=None)
        report={"signals":evaluation["events"],"evaluation":evaluation,"signal_intelligence":data}
        full.attach_decision_times(report)
        self.assertEqual(report["signals"][0]["candidate_id"],1)
        self.assertEqual(report["signals"][0]["candidate_5m_status"],"OBSERVED")
        self.assertIsNone(report["signals"][0]["candidate_5m_retrace_proxy"])


if __name__=="__main__":
    unittest.main()
