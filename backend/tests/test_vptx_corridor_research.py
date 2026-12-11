import pytest
from app.scanner.vptx_corridor_research import prior_displacement,adapt_corridor
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_live_worker import NOW

def test_displacement_excludes_current_outlier():
    ticks=[{"price":100+i*2} for i in range(61)]
    a=prior_displacement(ticks)
    ticks[-1]["price"]=100000
    assert prior_displacement(ticks)==a=={"samples":59,"p90":2}
    assert prior_displacement([{"price":100}]*61) is None

def candidate(side, blockers=()):
    def p(x): return 100+side*x
    return dict(pattern="V_REVERSAL",direction="BUY" if side==1 else "SELL",
                price=p(1),setup_ready=not blockers,control_shift=False,
                unit=1,impulse=20,micro_pivot=p(3),pivot_margin=.5,
                entry_limit=p(4),extreme_price=p(0),invalidation_price=p(-1),
                calibration={},arm_blockers=list(blockers),evidence=[],score=80,
                pressure={"absorption":True,"failed_continuation":True})

@pytest.mark.parametrize("side",[1,-1])
def test_prior_corridor_expands_only_within_all_risk_caps(side):
    c=candidate(side)
    q=adapt_corridor(c,{"p90":3,"samples":59},{"bid":100,"ask":100.5})
    assert side*(q["entry_limit"]-c["entry_limit"])==pytest.approx(1.25)
    assert q["invalidation_price"]==c["invalidation_price"]
    assert q["micro_pivot"]==c["micro_pivot"]
    assert q["control_shift"] is False
    m=q["calibration"]["corridor_research"]
    assert m["risk_at_adjusted_limit"]<=1.25*m["risk_at_original_limit"]
    assert m["status"]=="EXTENDED_PREARM"
    blocked=adapt_corridor(candidate(side,["ABSORPTION"]),{"p90":3},{"bid":100,"ask":100.5})
    assert not blocked["setup_ready"]
    assert blocked["arm_blockers"]==["ABSORPTION"]
    assert blocked["entry_limit"]==c["entry_limit"]
    assert adapt_corridor(c,{"p90":3},{"bid":100,"ask":103})["entry_limit"]==c["entry_limit"]
    assert adapt_corridor(c,{"p90":1},{"bid":100,"ask":100.5})["entry_limit"]==c["entry_limit"]

@pytest.mark.parametrize("side",[1,-1])
def test_original_impulse_cap_and_frozen_limit_are_not_moved_after_arm(side):
    c=candidate(side)
    q=adapt_corridor(c,{"p90":3},{"bid":100,"ask":100.5})
    clipped=adapt_corridor({**c,"impulse":10}, {"p90":3},{"bid":100,"ask":100.5})
    assert clipped["entry_limit"]==c["entry_limit"]
    s=LiveScanner()
    a=s._lifecycle("NIFTY",q,NOW,NOW)
    assert a["status"]=="ARMED"
    # Later recalculation cannot widen existing ARMED geometry.
    next_c={**q,"price":100+side*5,"entry_limit":100+side*10,"control_shift":False}
    out=s._lifecycle("NIFTY",next_c,NOW+1,NOW+1)
    assert out["status"]=="ARMED"
    assert out["entry_limit"]==q["entry_limit"]
    assert out["entry_at_ms"] is None
    # Outside the frozen bound stays MISSED even with fresh transfer.
    out=s._lifecycle("NIFTY",{**next_c,"price":100+side*6,"control_shift":True},NOW+2,NOW+2)
    assert out["status"]=="MISSED"
    assert out["lifecycle_reason"]=="NO_CHASE_BOUNDARY"

@pytest.mark.parametrize("side",[1,-1])
def test_observed_transfer_inside_revised_corridor_only(side):
    c=candidate(side)
    q=adapt_corridor(c,{"p90":3},{"bid":100,"ask":100.5})
    new={**q,"price":100+side*5,"control_shift":True}
    for setup,expected in [(c,"MISSED"),(q,"TRIGGERED")]:
        s=LiveScanner()
        s._lifecycle("NIFTY",setup,NOW,NOW)
        out=s._lifecycle("NIFTY",new,NOW+1,NOW+1)
        assert out["status"]==expected
        if expected=="TRIGGERED":
            assert out["entry_price"]==new["price"]
