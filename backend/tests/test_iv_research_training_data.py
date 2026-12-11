from copy import deepcopy
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.scanner.iv_skew_flip.alerts.research_training_data import (
    assemble, NUMERIC, CATEGORICAL, FEATURE_NAMES,
)

NS=10**9
IST=ZoneInfo("Asia/Kolkata")
DAYS=["2026-12-01","2026-12-02","2026-12-03","2026-12-04",
      "2026-12-07","2026-12-08","2026-12-09","2026-12-10"]


def report(day):
    stamp=int(datetime.fromisoformat(day+"T10:00:00").replace(tzinfo=IST).timestamp())*NS
    policy={"contract":"iv-directional-risk-policy-v1","indices":{
        s:{"early_horizon":5,"strong_horizon":15,"adverse_bps":2.0,
           "favorable_bps":3.0,"strong_bps":8.0} for s in ("NIFTY","BANKNIFTY")}}
    rows=[]
    for symbol in ("NIFTY","BANKNIFTY"):
        for i in range(3):
            adverse=i==0
            features=dict.fromkeys(NUMERIC)
            features.update(dict.fromkeys(CATEGORICAL))
            features.update(strategy="IV_VOLUME_MOMENTUM",direction="BULLISH",futures_evidence_status="ignored")
            chart=dict.fromkeys(FEATURE_NAMES)
            chart.update(daily_high_distance_bps=5.0,weekly_high_distance_bps=12.0)
            rows.append({"candidate_id":len(rows)+1,"underlying":symbol,"strategy":"IV_VOLUME_MOMENTUM",
                "direction":"BULLISH","decision":"ACCEPTED" if i<2 else "RANKED_OUT",
                "decision_ns":stamp+i*NS,"reference_spot":25000.0,
                "reference_source_ns":stamp+i*NS,"features":features,"chart_features":chart,
                "observations":15,"directional_labels":{"early_horizon_complete":True,
                    "strong_horizon_complete":True,"early_adverse_target":adverse,
                    "strong_move_target":not adverse},
                "outcomes":{"5":{"source_ns":stamp+(i+5)*NS,"mae_bps":3.0 if adverse else 1.0,"mfe_bps":1.0},
                            "15":{"source_ns":stamp+(i+15)*NS,"mae_bps":3.0 if adverse else 1.0,
                                  "mfe_bps":3.0 if adverse else 9.0}}})
    return {"contract":"iv-alert-decision-replay-v1","session_date":day,
        "qualified_setup_research":{"contract":"iv-qualified-setup-research-v1",
            "feature_contract":"iv-accepted-signal-features-v1","chart_feature_contract":"iv-daily-weekly-chart-features-v1",
            "directional_label_contract":"iv-directional-outcome-labels-v1",
            "population":"QUALIFIED_CANDIDATES_BEFORE_PUBLICATION","directional_label_policy":policy,
            "chart_as_of_ns":stamp-3600*NS,"rows":rows}}


def build(reports):
    return assemble(reports,train_end=DAYS[1],calibration_end=DAYS[4])


def test_chronological_split_embargo_group_weights_and_no_leakage():
    result=build([report(d) for d in reversed(DAYS)])
    splits=result["splits"]
    assert splits["train"]["sessions"]==DAYS[:2]
    assert splits["calibration"]["sessions"]==DAYS[3:5]
    assert splits["test"]["sessions"]==DAYS[6:]
    assert result["excluded_embargo_sessions"]==[DAYS[2],DAYS[5]]
    assert result["minimum_coverage_pass"] and not result["training_ready"]
    rows=splits["train"]["rows"]
    assert len(rows)==12
    assert len({r["correlation_group"] for r in rows})==4
    assert all(r["sample_weight"]==pytest.approx(1/3) for r in rows)
    assert all(set(r["features"])==set(result["feature_names"]) for r in rows)
    assert all("decision" not in r["features"] and "futures_evidence_status" not in r["features"] for r in rows)
    assert any(r["baseline_decision"]=="RANKED_OUT" for r in rows)


def test_censored_positive_not_mixed_into_complete_cohort():
    reports=[report(d) for d in DAYS]
    row=reports[0]["qualified_setup_research"]["rows"][0]
    row["observations"]=3
    row["directional_labels"].update(early_horizon_complete=False,strong_horizon_complete=False,
                                    strong_move_target=None)
    result=build(reports)
    assert result["splits"]["train"]["summary"]["NIFTY"]["censored_rows"]==1
    assert len(result["splits"]["train"]["rows"])==11


def test_duplicate_session_policy_leak_and_cross_session_outcome_rejected():
    reports=[report(d) for d in DAYS]
    with pytest.raises(ValueError,match="duplicate replay session"):
        build(reports+[reports[0]])
    bad=deepcopy(reports)
    bad[1]["qualified_setup_research"]["directional_label_policy"]["indices"]["NIFTY"]["adverse_bps"]=3
    with pytest.raises(ValueError,match="mixed directional"):
        build(bad)
    bad=deepcopy(reports)
    bad[0]["qualified_setup_research"]["rows"][0]["features"]["future_return"]=99
    with pytest.raises(ValueError,match="feature schema"):
        build(bad)
    bad=deepcopy(reports)
    bad[0]["qualified_setup_research"]["rows"][0]["outcomes"]["15"]["source_ns"]+=86400*NS
    with pytest.raises(ValueError,match="crosses session"):
        build(bad)
    with pytest.raises(ValueError,match="at least two"):
        build(reports[:5])


def test_class_coverage_blocker():
    reports=[report(d) for d in DAYS]
    for rep in reports:
        for row in rep["qualified_setup_research"]["rows"]:
            row["directional_labels"]["early_adverse_target"]=False
            row["outcomes"]["5"]["mae_bps"]=1.0
    result=build(reports)
    assert not result["minimum_coverage_pass"]
    assert "test:NIFTY:early_adverse_target:MISSING_CLASS" in result["minimum_coverage_blockers"]


def test_strict_tape_provenance_gate_never_certifies_training():
    from hashlib import sha256
    reports=[report(day) for day in DAYS]
    kwargs=dict(train_end=DAYS[1],calibration_end=DAYS[4],require_verified_tapes=True)
    with pytest.raises(ValueError,match="verified tape evidence"):
        assemble(reports,**kwargs)
    for item in reports:
        day=item["session_date"]
        item["performance"]={"frames":750}
        item["indices"]={s:{"frames":375} for s in ("NIFTY","BANKNIFTY")}
        item["tape_verification"]={"contract":"iv-verified-tape-prefix-v1",
            "session_date":day,"generation":"a"*32,"sha256":sha256(day.encode()).hexdigest(),
            "frames":750,"bytes":10000,"lossless_offered_prefix":True,
            "training_ready":False,"source_authenticity_verified":False,
            "runtime_parity":False,"complete_session_certified":False,
            "indices":{s:{"frames":375,"regular_frames":375,"regular_live_frames":375,
                "regular_minute_buckets":375,"live_minute_buckets":375,
                "distinct_regular_spot_updates":375} for s in ("NIFTY","BANKNIFTY")}}
    result=assemble(reports,**kwargs)
    assert len(result["verified_tape_evidence"])==len(DAYS)
    assert not result["training_ready"] and not result["source_authenticity_certified"]
    reports[0]["tape_verification"]["indices"]["BANKNIFTY"]["regular_minute_buckets"]=374
    with pytest.raises(ValueError,match="incomplete verified"):
        assemble(reports,**kwargs)
