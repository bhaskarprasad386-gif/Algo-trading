import json
from hashlib import sha256
from types import SimpleNamespace
import pytest
from app.scanner.vptx_rsi_quality_research import confirmation
from app.scanner.vptx_actual_outcomes import ObserverScanner,replay_outcomes
from benchmarks.benchmark_vptx_incremental import make_frames
from tests.test_vptx_live_worker import NOW

@pytest.mark.parametrize("direction,rsi,expected",[
    ("BUY",59.99,False),("BUY",60,True),("BUY",75,True),
    ("SELL",40.01,False),("SELL",40,True),("SELL",25,True),
    ("BUY",None,False),("SELL",float("nan"),False)])
def test_directional_rsi_boundary(direction,rsi,expected):
    assert confirmation(direction,rsi)["qualified"] is expected

@pytest.mark.parametrize("direction",["BUY","SELL"])
def test_armed_entry_needs_rsi_and_preserves_no_chase(direction):
    s=ObserverScanner(True,research_policy="rsi60_quality")
    side=1 if direction=="BUY" else -1
    def p(x): return 100+side*x
    c=dict(direction=direction,pattern="V_REVERSAL",setup_ready=True,
           control_shift=False,invalidation_price=p(-1),extreme_price=p(0),
           micro_pivot=p(.2),entry_limit=p(3),unit=1,score=80,price=p(0))
    assert s._lifecycle("NIFTY",c,NOW,NOW)["status"]=="ARMED"
    c={**c,"price":p(.8),"control_shift":True,"setup_ready":False}
    def step(n,rsi,price=None):
        s.advanced_context["NIFTY"]=SimpleNamespace(latest={"rsi":rsi},last_source_ms=NOW+n)
        return s._lifecycle("NIFTY",{**c,"price":p(price) if price is not None else c["price"]},NOW+n,NOW+n)
    assert step(1,50)["status"]=="ARMED"
    assert step(2,60 if side==1 else 40)["status"]=="TRIGGERED"
    assert step(3,60 if side==1 else 40,4)["status"]=="EXPANSION"
    # New isolated setup: RSI cannot bypass no-chase.
    s.states.clear()
    s._lifecycle("NIFTY",{**c,"control_shift":False,"setup_ready":True,"price":p(0)},NOW+4,NOW+4)
    assert step(5,60 if side==1 else 40,4)["status"]=="MISSED"

@pytest.mark.parametrize("direction",["BUY","SELL"])
def test_direct_entry_cannot_bypass_rsi(direction):
    s=ObserverScanner(True,research_policy="rsi60_quality")
    side=1 if direction=="BUY" else -1
    def p(x): return 100+side*x
    anchor=dict(extreme_price=p(0),micro_pivot=p(.2),entry_limit=p(3),
                invalidation_price=p(-1),unit=1,pivot_margin=.25,calibration={},
                armed_at_ms=None,armed_event_key=None,armed_pressure=None)
    c=dict(**anchor,direction=direction,pattern="V_REVERSAL",setup_ready=False,
           control_shift=True,score=80,price=p(.8),advanced_anchor=anchor)
    s.advanced_context["NIFTY"]=SimpleNamespace(latest={"rsi":50},last_source_ms=NOW)
    assert s._lifecycle("NIFTY",c,NOW,NOW)["status"]!="TRIGGERED"
    s.advanced_context["NIFTY"]=SimpleNamespace(latest={"rsi":60 if side==1 else 40},last_source_ms=NOW+1)
    assert s._lifecycle("NIFTY",c,NOW+1,NOW+1)["status"]=="TRIGGERED"

def test_paired_rsi_study_uses_same_advanced_configuration(tmp_path):
    raw=b"".join(json.dumps(f).encode()+b"\n" for f in make_frames())
    path=tmp_path/"rsi.jsonl"
    path.write_bytes(raw)
    r=replay_outcomes(path,sha256(raw).hexdigest(),"synthetic",research_policy="rsi60_quality")
    assert r["advanced_entry_enabled"]
    assert r["rsi_confirmation"]["both_comparison_engines_advanced_enabled"]
    assert r["paired_forward_observations"]>0
    assert not r["orders_enabled"] and not r["external_notifications_sent"]
    assert r["market_acceptance"]["status"]=="NOT_CERTIFIED"
