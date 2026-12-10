"""Direct-transfer outcome tests, detached from all production I/O."""
import pytest

from app.scanner.vptx_direct_shadow import DirectStudy, geometry

PATTERN="V_REVERSAL"


def candidate(direction="BUY",price=100):
    side=1 if direction=="BUY" else -1
    return {"pattern":PATTERN,"direction":direction,"unit":1.0,
            "pivot_margin":.25,"direct_entry_ready":True,
            "direct_pivot":price-side,"invalidation_price":price-2*side,
            "entry_limit":price+3*side,
            "pattern_geometry_shadow":{"direct_entry_ready":True,
                 "pivot":price-side*.5,"invalidation":price-side,
                 "entry_limit":price+2*side}}


def study():
    return DirectStudy(("NIFTY","BANKNIFTY"),(PATTERN,),(2,4))


def cohort(report,variant,direction="BUY",h=4,symbol="NIFTY"):
    return next(c for c in report["cohorts"] if c["variant"]==variant and
                c["direction"]==direction and c["horizon"]==h and c["underlying"]==symbol)


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_geometry_requires_prior_pivot_no_chase_and_context(direction,side):
    c=candidate(direction)
    plain=geometry(c,"COMMON_DIRECT",100,{})
    specific=geometry(c,"PATTERN_DIRECT",100,{})
    assert plain["risk"]==2 and specific["risk"]==1
    assert geometry(c,"PATTERN_CONTEXT",100,{}) is None
    m={direction:{}}
    buffered=geometry(c,"PATTERN_CONTEXT_BUFFER",100,m)
    assert buffered["risk"]==1.5 and buffered["target"]==specific["target"]
    assert buffered["limit"]==specific["limit"]
    assert geometry(c,"PATTERN_DIRECT",100+3*side,m) is None
    assert geometry(c,"PATTERN_DIRECT",100-.4*side,m) is None


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_direct_without_prearm_and_later_baseline_association(direction,side):
    s=study()
    c=candidate(direction)
    m={direction:{}}
    s.observe("NIFTY",100,[c],[],m,True)
    alert={"pattern":PATTERN,"direction":direction,"status":"TRIGGERED"}
    s.observe("NIFTY",100+.5*side,[c],[alert],m,True)
    s.observe("NIFTY",100+2*side,[c],[],m,True)
    report=s.report()
    for v in ("COMMON_DIRECT","PATTERN_DIRECT","PATTERN_CONTEXT","PATTERN_CONTEXT_BUFFER"):
        x=cohort(report,v,direction)
        assert x["opportunities"]==x["target_first"]==1
        assert x["without_same_observation_baseline"]==1
        assert x["later_baseline"]==1 and x["mean_lead_observations"]==1
    assert cohort(report,"COMMON_DIRECT",direction,symbol="BANKNIFTY")["opportunities"]==0


def test_buffer_sensitivity_same_target_and_first_touch():
    s=study()
    c=candidate()
    m={"BUY":{}}
    s.observe("NIFTY",100,[c],[],m,True)
    s.observe("NIFTY",98.8,[],[],m,True)
    s.observe("NIFTY",101,[],[],m,True)
    report=s.report()
    assert cohort(report,"PATTERN_CONTEXT")["invalidation_first"]==1
    assert cohort(report,"PATTERN_CONTEXT_BUFFER")["target_first"]==1


def test_missing_quote_never_opens_and_gap_censors_all_horizons():
    s=study()
    c=candidate()
    s.observe("NIFTY",100,[c],[],{},False)
    s.observe("NIFTY",100,[c],[],{},True)
    s.observe("NIFTY",102,[c],[],{},True,uncertain="GAP")
    report=s.report()
    for h in (2,4):
        x=cohort(report,"COMMON_DIRECT",h=h)
        assert x["opportunities"]==x["censored"]==1
        assert x["target_first"]==0


def test_rearm_requires_retired_and_materially_distinct_structure():
    s=study()
    c=candidate()
    s.observe("NIFTY",100,[c],[],{},True)
    s.observe("NIFTY",100,[c],[],{},True)
    s.observe("NIFTY",97,[c],[],{},True)
    s.observe("NIFTY",100,[c],[],{},True)
    new=candidate(price=96)
    s.observe("NIFTY",96,[new],[],{},True)
    report=s.report()
    x=cohort(report,"COMMON_DIRECT")
    assert x["opportunities"]==2 and x["invalidation_first"]==1 and x["censored"]==1


def test_horizon_no_touch_is_not_resolved_or_win():
    s=study()
    c=candidate()
    for _ in range(5):
        s.observe("NIFTY",100,[c],[],{},True)
    x=cohort(s.report(),"COMMON_DIRECT")
    assert x["opportunities"]==x["no_touch"]==1
    assert x["target_first_fraction_of_resolved"] is None


def daily_view(direction="BUY"):
    return {"quality":"PREVIOUS_SESSION_SPOT_CONTEXT",
            "range_position":.25 if direction=="BUY" else .75,
            "previous_close":100,"close_deviation":-1 if direction=="BUY" else 1,
            "month_context":{"coverage":"OBSERVED_SESSIONS_ONLY","high":110,"low":90},
            "rejection":{"quality":"SAMPLED_SPOT_CONTEXT",
                         "pdl":"RECLAIM_OBSERVED","pdh":"RECLAIM_OBSERVED"}}


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_historical_labels_frozen_and_reconcile_without_changing_direct_policy(direction,side):
    baseline,studied=study(),study()
    view=daily_view(direction)
    c=candidate(direction)
    memory={direction:{}}
    baseline.observe("NIFTY",100,[c],[],memory,True)
    studied.observe("NIFTY",100,[c],[],memory,True,daily_view=view)
    # Mutate the supplied view after entry; outcomes must retain frozen labels.
    view["range_position"]=.9 if side==1 else .1
    view["rejection"].update(pdl="BREACH_EXTENDING",pdh="BREACH_EXTENDING")
    view["close_deviation"]=20
    for x in (baseline,studied):
        x.observe("NIFTY",100+side*2,[],[],memory,True,daily_view=view)
    a,b=baseline.report(),studied.report()
    assert a["cohorts"]==b["cohorts"]
    rows=[x for x in b["historical_cohorts"] if x["variant"]=="COMMON_DIRECT" and x["horizon"]==4]
    assert {x["dimension"]:x["label"] for x in rows}=={
        "prior_range":"PRIOR_RANGE_OPPOSITE_HALF","month_range":"INSIDE_OBSERVED_MONTH",
        "rejection":"SUPPORTIVE_REJECTION"}
    assert all(x["target_first"]==x["total"]==1 for x in rows)


def test_unknown_context_censors_and_no_touch_reconcile():
    s=study()
    c=candidate()
    s.observe("NIFTY",100,[c],[],{},True)
    s.observe("NIFTY",100,[],[],{},True)
    s.observe("NIFTY",100,[],[],{},True)
    s.censor("NIFTY","GAP")
    report=s.report()
    rows=[x for x in report["historical_cohorts"] if x["variant"]=="COMMON_DIRECT"]
    assert len(rows)==6
    assert all(x["label"]=="UNKNOWN" and x["total"]==1 for x in rows)
    assert all(x["no_touch"]==1 for x in rows if x["horizon"]==2)
    assert all(x["censored"]==1 for x in rows if x["horizon"]==4)


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_structural_retirement_when_pattern_absent(direction,side):
    s=study()
    s.observe("NIFTY",100,[candidate(direction)],[],{},True)
    # The old corridor was breached while no pattern was produced.
    s.observe("NIFTY",100-3*side,[],[],{},True)
    # Return inside that old corridor with materially distinct geometry.
    s.observe("NIFTY",100+1.5*side,[candidate(direction,100+1.5*side)],[],{},True)
    x=cohort(s.report(),"COMMON_DIRECT",direction)
    assert x["opportunities"]==2 and x["invalidation_first"]==1 and x["censored"]==1


def liquidity(direction="BUY", **overrides):
    return {direction: {"continuation":False,"terminal_flow_coverage":.8,
                        "terminal_flow_favorable":True,"quote_pressure_agreement":True,
                        **overrides}}


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_combined_variants_have_identical_geometry_and_causal_outcomes(direction,side):
    s=study()
    m={direction:{"expansion_seen":True}}
    s.observe("NIFTY",100,[candidate(direction)],[],m,True,
              microstructure=liquidity(direction))
    for v in ("PATTERN_CONTEXT","PATTERN_CONTEXT_LIQUIDITY","PATTERN_CONTEXT_EXPANSION_LIQUIDITY"):
        item=next(i for i in s.active["NIFTY"] if i["variant"]==v)
        assert item["risk"]==1 and item["target"]==100+side and item["samples"]==0
    s.observe("NIFTY",100+side,[],[],{},True)
    report=s.report()
    base=cohort(report,"PATTERN_CONTEXT",direction)
    for v in ("PATTERN_CONTEXT_LIQUIDITY","PATTERN_CONTEXT_EXPANSION_LIQUIDITY"):
        row=cohort(report,v,direction)
        assert row["opportunities"]==row["target_first"]==1
        assert row["mean_mfe_r"]==base["mean_mfe_r"]
        assert row["without_same_observation_baseline"]==1


@pytest.mark.parametrize("evidence,reason",[
    (None,"CONTINUATION_UNKNOWN"),
    (liquidity(continuation=True),"ADVERSE_CONTINUATION"),
    (liquidity(continuation=None),"CONTINUATION_UNKNOWN"),
    (liquidity(terminal_flow_coverage=.59),"FLOW_COVERAGE_UNAVAILABLE"),
    (liquidity(terminal_flow_favorable=False),"FAVORABLE_FLOW_NOT_CONFIRMED"),
    (liquidity(quote_pressure_agreement=None),"LIQUIDITY_TRANSFER_NOT_CONFIRMED"),
])
def test_unknown_or_adverse_liquidity_does_not_open_new_variants(evidence,reason):
    s=study()
    s.observe("NIFTY",100,[candidate()],[],{"BUY":{"expansion_seen":True}},True,
              microstructure=evidence)
    report=s.report()
    assert cohort(report,"PATTERN_CONTEXT")["opportunities"]==1
    for v in ("PATTERN_CONTEXT_LIQUIDITY","PATTERN_CONTEXT_EXPANSION_LIQUIDITY"):
        assert cohort(report,v)["opportunities"]==0
        q=next(x for x in report["liquidity_qualification"] if x["underlying"]=="NIFTY" and
               x["variant"]==v and x["direction"]=="BUY")
        assert q["reasons"]=={reason:1}


def test_expansion_gate_is_separate_and_later_evidence_never_backfills():
    s=study()
    m={"BUY":{"expansion_seen":False}}
    s.observe("NIFTY",100,[candidate()],[],m,True,microstructure=liquidity())
    assert any(i["variant"]=="PATTERN_CONTEXT_LIQUIDITY" for i in s.active["NIFTY"])
    assert not any(i["variant"]=="PATTERN_CONTEXT_EXPANSION_LIQUIDITY" for i in s.active["NIFTY"])
    m["BUY"]["expansion_seen"]=True
    s.observe("NIFTY",100,[candidate()],[],m,True,microstructure=liquidity())
    strict=next(i for i in s.active["NIFTY"] if i["variant"]=="PATTERN_CONTEXT_EXPANSION_LIQUIDITY")
    assert strict["samples"]==0
    s.censor("NIFTY","GAP")
    report=s.report()
    assert cohort(report,"PATTERN_CONTEXT_EXPANSION_LIQUIDITY")["censored"]==1


def paired(report,variant="PATTERN_CONTEXT_LIQUIDITY",direction="BUY",h=4):
    return next(x for x in report["paired_filter_outcomes"] if
                x["filter"]==variant and x["direction"]==direction and
                x["horizon"]==h and x["underlying"]=="NIFTY")


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_paired_filter_counts_rejected_winners_and_avoided_invalidations(direction,side):
    s=study()
    m={direction:{"expansion_seen":True}}
    # Accepted winner.
    s.observe("NIFTY",100,[candidate(direction)],[],m,True,microstructure=liquidity(direction))
    s.observe("NIFTY",100+side*3,[],[],m,True)
    # Rejected winner: measuring only selected entries would conceal this.
    s.observe("NIFTY",100+side*5,[candidate(direction,100+side*5)],[],m,True)
    s.observe("NIFTY",100+side*8,[],[],m,True)
    # Rejected invalidation.
    s.observe("NIFTY",100+side*10,[candidate(direction,100+side*10)],[],m,True,
              microstructure=liquidity(direction,continuation=True))
    s.observe("NIFTY",100+side*8,[],[],m,True)
    r=s.report()
    for variant in ("PATTERN_CONTEXT_LIQUIDITY","PATTERN_CONTEXT_EXPANSION_LIQUIDITY"):
        x=paired(r,variant,direction)
        assert x["baseline"]["total"]==3
        assert x["accepted"]["target_first"]==1
        assert x["rejected"]["target_first"]==x["rejected"]["invalidation_first"]==1
        assert x["opportunity_retention"]==pytest.approx(1/3)
        assert x["target_retention"]==.5 and x["invalidation_exclusion"]==1
        assert x["reasons"]["CONTINUATION_UNKNOWN"]["target_first"]==1
        assert x["reasons"]["ADVERSE_CONTINUATION"]["invalidation_first"]==1


def test_paired_labels_freeze_and_keep_censor_no_touch_separate():
    s=study()
    m={"BUY":{"expansion_seen":False}}
    s.observe("NIFTY",100,[candidate()],[],m,True,microstructure=liquidity())
    m["BUY"]["expansion_seen"]=True
    s.observe("NIFTY",100,[candidate()],[],m,True,microstructure=liquidity())
    s.observe("NIFTY",100,[],[],m,True)
    s.censor("NIFTY","GAP")
    r=s.report()
    loose=paired(r,h=2)
    strict=paired(r,"PATTERN_CONTEXT_EXPANSION_LIQUIDITY",h=2)
    assert loose["accepted"]["no_touch"]==1
    assert strict["rejected"]["no_touch"]==1
    assert strict["reasons"]["EXPANSION_NOT_OBSERVED"]["total"]==1
    assert strict["target_retention"] is None and strict["invalidation_exclusion"] is None
    assert paired(r)["accepted"]["censored"]==1
    assert paired(r,"PATTERN_CONTEXT_EXPANSION_LIQUIDITY")["rejected"]["censored"]==1
    # The separately simulated strict variant may enter later; the paired
    # comparison never rewrites eligibility at the original opportunity.
    assert cohort(r,"PATTERN_CONTEXT_EXPANSION_LIQUIDITY")["opportunities"]==1


def test_paired_report_empty_baseline_and_accounting_guard():
    s=study()
    assert s.report()["paired_filter_outcomes"]==[]
    s.observe("NIFTY",100,[candidate()],[],{"BUY":{}},True)
    s.censor("NIFTY","GAP")
    s.paired_counts.clear()
    with pytest.raises(ValueError,match="missing paired filter cohort"):
        s.report()


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_same_observation_baseline_never_claims_later_lead(direction,side):
    s=study()
    c=candidate(direction)
    a={"status":"TRIGGERED","pattern":PATTERN,"direction":direction}
    s.observe("NIFTY",100,[c],[a],{},True)
    s.observe("NIFTY",100+side*.5,[],[a],{},True)
    s.observe("NIFTY",100+side*2,[],[],{},True)
    x=cohort(s.report(),"COMMON_DIRECT",direction)
    assert x["same_observation_baseline"]==1
    assert x["later_baseline"]==x["censored_later_baseline"]==0
    assert x["mean_lead_observations"] is None
    assert x["target_first"]==1


def test_lead_observed_before_gap_not_erased_or_counted_as_complete():
    s=study()
    s.observe("NIFTY",100,[candidate()],[],{},True)
    a={"status":"TRIGGERED","pattern":PATTERN,"direction":"BUY"}
    s.observe("NIFTY",100.5,[],[a],{},True)
    s.censor("NIFTY","GAP")
    for x in (cohort(s.report(),"COMMON_DIRECT",h=2),cohort(s.report(),"COMMON_DIRECT",h=4)):
        assert x["censored"]==x["censored_later_baseline"]==1
        assert x["mean_censored_lead_observations"]==1
        assert x["later_baseline"]==0
        assert x["mean_resolved_barrier_r"] is None
        assert x["mean_observed_terminal_r"] is None


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_actual_risk_normalization_penalizes_wider_stop_for_same_target(direction,side):
    s=study()
    s.observe("NIFTY",100,[candidate(direction)],[],{direction:{}},True)
    s.observe("NIFTY",100+side*1.25,[],[],{},True)
    report=s.report()
    a=cohort(report,"PATTERN_CONTEXT",direction)
    b=cohort(report,"PATTERN_CONTEXT_BUFFER",direction)
    assert a["target_first"]==b["target_first"]==1
    assert a["mean_resolved_barrier_r"]==1
    assert b["mean_resolved_barrier_r"]==pytest.approx(2/3)
    assert a["mean_observed_terminal_r"]==1.25
    assert b["mean_observed_terminal_r"]==pytest.approx(1.25/1.5)
    assert a["mean_initial_risk_noise_units"]==1
    assert b["mean_initial_risk_noise_units"]==1.5


def test_invalidation_overshoot_and_no_touch_not_mislabeled_as_barrier_reward():
    s=study()
    s.observe("NIFTY",100,[candidate()],[],{},True)
    s.observe("NIFTY",97,[],[],{},True)
    x=cohort(s.report(),"COMMON_DIRECT")
    assert x["mean_resolved_barrier_r"]==-1
    assert x["mean_observed_terminal_r"]==-1.5
    assert x["no_baseline_observed"]==1
    s=study()
    s.observe("NIFTY",100,[candidate()],[],{},True)
    s.observe("NIFTY",100.5,[],[],{},True)
    s.observe("NIFTY",101,[],[],{},True)
    x=cohort(s.report(),"COMMON_DIRECT",h=2)
    assert x["no_touch"]==1 and x["mean_resolved_barrier_r"] is None
    assert x["mean_observed_terminal_r"]==.5
