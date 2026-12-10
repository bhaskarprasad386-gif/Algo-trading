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
