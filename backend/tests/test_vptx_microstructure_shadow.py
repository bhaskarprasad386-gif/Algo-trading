"""Deterministic research fixtures, no broker or order I/O."""
import pytest

from app.scanner.vptx_microstructure_shadow import (
    MicrostructureStudy, features, microprice_pressure, qualify, snapshot_ofi,
)


def row(price, side=1):
    return {"price":price,"bid":price-.025,"ask":price+.025,
            "bid_qty":150 if side==1 else 50,"ask_qty":50 if side==1 else 150}


def tape(prices, side=1):
    rows=[row(p,side) for p in prices]
    ticks=[{"volume_delta":10,"buy_volume":10 if side==1 else 0,
            "sell_volume":0 if side==1 else 10} for _ in prices[1:]]
    return rows,ticks


def test_quote_pressure_and_ofi_mirror_and_invalid_quotes():
    a,b=row(100,-1),row(100,1)
    assert microprice_pressure(a)==-.5
    assert microprice_pressure(b)==.5
    assert snapshot_ofi(a,b)==.5
    assert snapshot_ofi(b,a)==-.5
    bad={**b,"ask":b["bid"]}
    assert snapshot_ofi(a,bad) is None
    assert microprice_pressure(bad) is None


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_sweep_is_breach_then_reclaim_not_just_extreme(direction,side):
    base=[100,101]*12
    terminal=[100.3,99.8,99.2,99.4,99.6,99.8,100,100.2]
    prices=[p if side==1 else 200-p for p in base+terminal]
    rows,ticks=tape(prices,side)
    e=features(rows,ticks)[direction]
    assert e["sweep_reclaim"] and e["cvd_divergence_proxy"]
    assert e["quote_pressure_agreement"] is True
    assert e["continuation"] is False
    assert not features(rows[:-1],ticks[:-1])
    rows[-1]=row(99.7 if side==1 else 100.3,side)
    assert features(rows,ticks)[direction]["sweep_reclaim"] is False


def test_continuation_and_partial_flow_are_not_reversal_permission():
    prices=[100,101]*12+[100,99,98,97,96,95,94,93]
    rows,ticks=tape(prices,-1)
    assert features(rows,ticks)["BUY"]["continuation"] is True
    for t in ticks:
        t["buy_volume"]=t["sell_volume"]=0
    e=features(rows,ticks)["BUY"]
    assert e["continuation"] is None and e["cvd_divergence_proxy"] is None
    rows[-1]["bid_qty"]=None
    assert features(rows,ticks)["BUY"]["quote_pressure_agreement"] is None


def setup():
    return {"direction":"BUY","pattern":"SWING_EXHAUSTION","status":"WATCH",
            "opportunity_components":{"adverse_impulse":20},
            "opportunity_pressure":{"absorption":True,"failed_continuation":True,
                "micro_flow_coverage":.9,"latest_favorable_volume":10,
                "latest_adverse_volume":0}}


def evidence():
    return {"continuation":False,"sweep_reclaim":True,
            "quote_pressure_agreement":True,"terminal_flow_favorable":True,
            "unit":1,"extreme":99,"reference":100}


def test_sweep_specific_risk_and_continuation_guard():
    c,e=setup(),evidence()
    x=qualify(c,"BUY",100.5,100,e,None)
    assert x["route"]=="SWEEP_RECLAIM" and x["invalidation"]==98
    assert qualify(c,"BUY",103,100,e,None) is None
    assert qualify(c,"BUY",100.5,100,{**e,"continuation":True},None) is None
    assert qualify(c,"BUY",100.5,100,{**e,"continuation":None},None) is None
    c["opportunity_pressure"]["absorption"]=False
    assert qualify(c,"BUY",100.5,100,e,None) is None


def test_enriched_route_needs_additional_evidence():
    c=setup()
    ordinary={"risk":2,"invalidation":98,"price":100,"direction":"BUY",
              "pattern":"SWING_EXHAUSTION"}
    e={"continuation":False,"quote_pressure_agreement":True}
    assert qualify(c,"BUY",100,99,e,ordinary)["route"]=="ENRICHED_ANTICIPATION"
    assert qualify(c,"BUY",100,99,{"continuation":False},ordinary) is None


def test_episode_outcome_first_touch_and_gap_censor():
    s=MicrostructureStudy(("NIFTY","BANKNIFTY"),4)
    mem={"BUY":{}}
    args=(mem,[setup()],[],{"BUY":evidence()},lambda *x:None)
    s.observe("NIFTY",100,99.5,*args)
    s.observe("NIFTY",100.5,100,*args)
    key="SWEEP_RECLAIM:BUY:"
    assert s.counts["NIFTY"][key+"OPPORTUNITY"]==1
    assert s.counts["NIFTY"][key+"TARGET_FIRST"]==0
    s.observe("NIFTY",102,100.5,*args)
    assert s.counts["NIFTY"][key+"TARGET_FIRST"]==1
    s.observe("BANKNIFTY",100,99.5,{"BUY":{}},[setup()],[],{"BUY":evidence()},lambda *x:None)
    s.censor("BANKNIFTY","GAP")
    assert s.counts["BANKNIFTY"][key+"CENSORED_GAP"]==1
    assert not s.active["BANKNIFTY"]
