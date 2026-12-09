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
