import pytest
from app.scanner.vptx_retest_research import RetestScanner,frozen_retest
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_live_worker import NOW

def candidate(side):
    def p(x): return 100+side*x
    return dict(pattern="V_REVERSAL",direction="BUY" if side==1 else "SELL",
        price=p(0),setup_ready=True,control_shift=False,unit=1,
        micro_pivot=p(2),pivot_margin=.25,entry_limit=p(5),
        extreme_price=p(0),invalidation_price=p(-1),calibration={},
        score=80,pressure={"absorption":True,"failed_continuation":True})

def step(s,c,i,**kw):
    return s._lifecycle("NIFTY",c,NOW+i,NOW+i,event_key=str(i),**kw)

def miss(s,side):
    c=candidate(side)
    assert step(s,c,0)["status"]=="ARMED"
    assert step(s,{**c,"price":100+side*6},1)["status"]=="MISSED"
    return c

def new_setup(c,side):
    return {**c,"price":100+side*1,"extreme_price":100+side*.5,
            "micro_pivot":100+side*3.2,"entry_limit":100+side*6,
            "invalidation_price":100}

@pytest.mark.parametrize("side",[1,-1])
def test_observed_retest_new_arm_then_actual_transfer(side):
    for scanner in (LiveScanner(),RetestScanner()):
        c=miss(scanner,side)
        pull={**c,"price":100+side*.5,"setup_ready":False}
        out=step(scanner,pull,2)
        assert out["status"]!="TRIGGERED"
        q=new_setup(c,side)
        out=step(scanner,q,3)
        if isinstance(scanner,RetestScanner):
            assert out["status"]=="ARMED"
            assert out["armed_at_ms"]==NOW+3
            assert out["entry_limit"]==c["entry_limit"]
            assert frozen_retest(out)["retest_event"]=="2"
            assert not out["trigger_ready"]
            out=step(scanner,{**q,"price":100+side*4,"control_shift":True},4)
            assert out["status"]=="TRIGGERED"
            assert out["entry_price"]==100+side*4
        else:
            assert out["status"]!="ARMED"

@pytest.mark.parametrize("side",[1,-1])
def test_no_retest_from_revision_or_duplicate_or_unqualified_setup(side):
    s=RetestScanner()
    c=miss(s,side)
    q=new_setup(c,side)
    pull={**c,"price":100+side*.5,"setup_ready":False}
    step(s,pull,2,transition=False)
    assert step(s,q,1)["status"]!="ARMED"
    step(s,pull,3)
    assert step(s,q,3)["status"]!="ARMED"
    assert step(s,{**q,"pressure":{"absorption":False}},4)["status"]!="ARMED"
    assert step(s,q,5,entry_evidence=False)["status"]!="ARMED"
    assert step(s,q,6)["status"]=="ARMED"

@pytest.mark.parametrize("side",[1,-1])
def test_old_invalidation_and_session_reset_end_retest(side):
    for reset in (False,True):
        s=RetestScanner()
        c=miss(s,side)
        step(s,{**c,"price":100+side*.5,"setup_ready":False},2)
        if reset:
            s.reset("NIFTY")
        else:
            step(s,{**c,"price":100-side*2,"setup_ready":False},3)
        assert not s._retests
        out=step(s,new_setup(c,side),4)
        assert not frozen_retest(out)

@pytest.mark.parametrize("side",[1,-1])
def test_second_no_chase_does_not_recycle_retest_anchor(side):
    s=RetestScanner()
    c=miss(s,side)
    step(s,{**c,"price":100+side*.5,"setup_ready":False},2)
    q=new_setup(c,side)
    assert step(s,q,3)["status"]=="ARMED"
    out=step(s,{**q,"price":100+side*6,"control_shift":True},4)
    assert out["status"]=="MISSED"
    assert out["lifecycle_reason"]=="NO_CHASE_BOUNDARY"
    assert not s._retests

@pytest.mark.parametrize("side",[1,-1])
def test_oversized_initial_jump_cannot_be_recovered_as_retest(side):
    s=RetestScanner()
    c=candidate(side)
    step(s,c,0)
    assert step(s,{**c,"price":100+side*10},1)["status"]=="MISSED"
    step(s,{**c,"price":100+side*.5,"setup_ready":False},2)
    assert not s._retests
    assert not frozen_retest(step(s,new_setup(c,side),3))
