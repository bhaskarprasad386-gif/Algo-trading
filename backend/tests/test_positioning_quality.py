"""Causal early-entry quality and trap regression tests, no live broker."""
from copy import deepcopy

import pytest

from app.scanner.short_covering_long_unwinding.entry_quality import trap_at, enrich_traps, quality
from app.scanner.short_covering_long_unwinding.live_engine import Setup, directional_scores
from app.scanner.short_covering_long_unwinding.live_worker import PositioningScanner
from tests.test_positioning_live import BASE, frame, row, append, index


def metrics(**kw):
    return {"price":100.,"unit":.5,"high":101.,"low":98.,"fast":1.,"slow":2.,
            "regime":"BALANCED","quote_quality":True,"flow":.4,"flow_coverage":.8,
            "basis_change":.5,"imbalance":.4,"window_vwap":99.,"bull_reclaim":False,
            "bear_reclaim":False,"buy_absorption_proxy":False,"sell_absorption_proxy":False,**kw}


def scores(up=65,down=8,groups=None):
    return {1:{"score":up,"coverage":1.,"supporting_groups":3,
               "groups":groups or {"price_pressure":1.,"quote_flow":.5,"futures_lead":.5}},
            -1:{"score":down,"coverage":1.,"supporting_groups":1,
                "groups":{"price_pressure":.1,"quote_flow":0.}}}


UNKNOWN={"classification":None,"source_ns":None}


@pytest.mark.parametrize("side",[1,-1])
def test_trap_cross_gradual_penetration_reclaim_and_symmetry(side):
    path=[100+side*x for x in (2,.1,-.1,-1.1,.4,1.4)]
    q=trap_at(path,100,side,1,"TEST")
    assert q["state"]=="RECLAIMED" and q["quality"]>.6
    assert q["inside_observations"]==2
    assert q["penetration_units"]==pytest.approx(1.1)
    assert q["reclaim_units"]==pytest.approx(1.4)


def test_unreclaimed_accepted_outside_and_failed_reclaim_not_score():
    assert trap_at([101,100,99,98,97],100,1,1,"L")["state"]=="ACCEPTED_OUTSIDE"
    q=trap_at([101,99,101,99.8],100,1,1,"L")
    assert q["state"]=="FAILED_RECLAIM" and q["quality"]==0
    q=trap_at([101,99,101,98.9],100,1,1,"L")
    assert q["state"]=="FAILED_RECLAIM" and q["quality"]==0
    assert trap_at([99,98,100,101],100,1,1,"L")["state"]=="NONE"


def test_session_trap_half_cap_and_local_not_double_counted():
    m=metrics(low=95.,high=105.,session_bull_reclaim="OPENING_LOW",
              session_bull_level=100.,unit=1.)
    prices=[101,100,98,99,101,102]
    enrich_traps([{"price":p} for p in prices],m)
    q=m["bull_trap"]
    assert q["source"]=="OPENING_LOW" and 0<q["quality"]<=.5
    assert directional_scores(m)[1]["groups"]["liquidity"]==q["quality"]
    m["low"]=100.
    enrich_traps([{"price":p} for p in prices],m)
    assert m["bull_trap"]["source"]=="LOCAL_LOW"
    assert directional_scores(m)[1]["groups"]["liquidity"]<=1


def test_quality_rejects_price_only_and_observed_conflict_not_missing_data():
    m=metrics()
    q=quality(m,scores(groups={"price_pressure":1.,"volume_structure":1.}),1)
    assert not q["arm_ready"] and "PRICE_ONLY_PRESSURE" in q["arm_reasons"]
    q=quality(metrics(flow=-.9,flow_coverage=.9,basis_change=-2.),scores(),1)
    assert not q["arm_ready"] and q["observed_conflict"]
    q=quality(metrics(flow=None,basis_change=None),scores(groups={"liquidity":.8}),1)
    assert q["arm_ready"] and not q["observed_conflict"]


def test_early_watch_not_a_late_or_distant_entry():
    assert quality(metrics(),scores(),1)["arm_ready"]
    q=quality(metrics(price=102),scores(),1)
    assert "STRUCTURE_ALREADY_CROSSED" in q["arm_reasons"]
    q=quality(metrics(high=115.),scores(),1)
    assert "STRUCTURE_TOO_DISTANT" in q["arm_reasons"]
    q=quality(metrics(regime="CHAOTIC_EVENT"),scores(),1)
    assert "CHAOTIC_STRUCTURE" in q["arm_reasons"]
    assert not quality(metrics(),scores(up=48,down=37),1)["arm_ready"]


def step(setup,m,s,ns,*,actionable=True,oi=UNKNOWN):
    fixed=setup.state in {"PRE_IMPULSE","TRIGGERED","ACTIVE","ACCELERATION","EXHAUSTION"}
    q={side:quality(m,s,side,pivot=setup.pivot if fixed and setup.direction==side else None,
                    arm_unit=setup.arm_unit if fixed and setup.direction==side else None) for side in (1,-1)}
    setup.step(m,s,oi,ns,actionable=actionable,readiness=q)


def test_failed_breakout_before_confirmation_invalidates_without_chasing():
    a=Setup();s=scores()
    step(a,metrics(),s,BASE-1);step(a,metrics(),s,BASE)
    assert a.state=="PRE_IMPULSE" and a.pivot==101.
    step(a,metrics(price=101.2,quote_quality=False),s,BASE+1)
    assert a.state=="PRE_IMPULSE" and a.attempted_break
    assert a.last_reason=="QUOTE_UNAVAILABLE_OR_WIDE"
    step(a,metrics(price=100.8),s,BASE+2)
    assert a.state=="INVALIDATED" and a.last_reason=="FAILED_BREAKOUT"
    assert [e["state"] for e in a.alerts]==["PRE_IMPULSE","INVALIDATED"]
    step(a,metrics(price=101.3),s,BASE+3)
    assert a.state=="INVALIDATED"  # pressure reset required, no duplicate arm


def test_minimum_break_and_failed_follow_through_use_fixed_arm_geometry():
    a=Setup();s=scores()
    step(a,metrics(),s,BASE-1);step(a,metrics(),s,BASE)
    step(a,metrics(price=101.01,unit=.01),s,BASE+1)
    assert a.state=="PRE_IMPULSE" and a.last_reason=="MINIMUM_BREAK_NOT_OBSERVED"
    # Arbitrarily delayed source event still triggers; no TTL or age threshold.
    step(a,metrics(price=101.2,unit=5.),s,BASE+7*3600*10**9,oi={"classification":"SHORT_COVERING","source_ns":BASE+7*3600*10**9,"interval_start_ns":BASE,"price_delta":1.2,"delta":-10})
    assert a.state=="TRIGGERED" and a.pivot==101 and a.arm_unit==.5
    step(a,metrics(price=100.7,unit=.01),s,BASE+7*3600*10**9+1)
    assert a.state=="INVALIDATED" and a.last_reason=="FAILED_FOLLOW_THROUGH"


def test_non_actionable_reprojection_cannot_mutate_a_setup():
    a=Setup();s=scores();step(a,metrics(),s,BASE-1);step(a,metrics(),s,BASE)
    before=deepcopy(a)
    step(a,metrics(price=103),s,BASE+1,actionable=False)
    assert a==before


def live_prefix():
    f=frame()
    prices=[26030+(4 if i%12 in (0,1) else 2 if i%12 in (2,3,4) else 0 if i%12 in (5,6,7,8) else 1) for i in range(48)]
    for i,p in enumerate(prices):
        r=row(i,p,oi=1000)
        f["tapes"]["NIFTY"]["future"][i]=r
        f["arrivals"]["NIFTY"]["future"][i]={**r,"ordinal":i+1}
    return f


def live_follow(f):
    for i,p in enumerate([26030.2,26030.6,26031.0,26031.5,26032,26032.4,26032.8,26033.2,26033.6,26034.1],48):
        append(f,row(i,p,oi=1000 if i<57 else 990))
    return f


def test_real_worker_quality_and_causal_stream():
    c=PositioningScanner();f=live_prefix()
    initial=c.step(f)
    assert initial["notification_stream"]["events"]==[]
    out=c.step(live_follow(f))
    e=out["notification_stream"]["events"]
    arm=next(a for a in e if a["state"]=="PRE_IMPULSE")
    trigger=next(a for a in e if a["state"]=="TRIGGERED")
    assert arm["setup_id"]==trigger["setup_id"]
    assert arm["event_id"]!=trigger["event_id"]
    assert arm["price"]<arm["trigger_level"]<trigger["price"]
    assert arm["positioning"] is None and trigger["positioning"]=="SHORT_COVERING"
    assert arm["ordinal"]<trigger["ordinal"]
    assert index(out)["entry_quality"]["bullish"]["directional_margin"]>0
    assert c.step(f,changed=False)["notification_stream"]==out["notification_stream"]
    assert PositioningScanner().step(f)["notification_stream"]["events"]==[]
    f["generation"]="new:2"
    changed=c.step(f)
    assert changed["notification_stream"]["events"]==[]
    assert changed["notification_stream"]["id"]!=out["notification_stream"]["id"]


def test_pressure_spike_and_single_weak_observation_do_not_churn():
    a=Setup();s=scores()
    step(a,metrics(),s,BASE)
    assert a.state=="PRESSURE_BUILDING" and not a.alerts
    step(a,metrics(),scores(up=10,down=8),BASE+1)
    step(a,metrics(),s,BASE+2)
    assert not a.alerts
    step(a,metrics(),s,BASE+3)
    assert a.state=="PRE_IMPULSE"
    step(a,metrics(),scores(up=10,down=8),BASE+4)
    assert a.state=="PRE_IMPULSE"
    step(a,metrics(),s,BASE+5)
    assert a.state=="PRE_IMPULSE"
    step(a,metrics(price=97),s,BASE+6)
    assert a.state=="INVALIDATED" and a.last_reason=="STRUCTURAL_INVALIDATION"
    step(a,metrics(),scores(up=10,down=8),BASE+7)
    for n in range(8,20):
        step(a,metrics(),s,BASE+n)
    assert [e["state"] for e in a.alerts]==["PRE_IMPULSE","INVALIDATED"]
    for n in (20,21):
        step(a,metrics(price=102,high=103,low=100,window_vwap=101),s,BASE+n)
    assert a.state=="PRE_IMPULSE" and a.pivot==103


def test_two_weak_observations_invalidate_without_time_gate():
    a=Setup();s=scores()
    step(a,metrics(),s,BASE)
    step(a,metrics(),s,BASE+1)
    step(a,metrics(),scores(up=10,down=8),BASE+2)
    assert a.state=="PRE_IMPULSE"
    step(a,metrics(),scores(up=10,down=8),BASE+3)
    assert a.state=="INVALIDATED"


@pytest.mark.parametrize("side",[1,-1])
def test_direct_micro_transfer_requires_new_trade_and_never_chases(side):
    m=metrics(price=100.,micro_high=99.8,micro_low=100.2,fast=side,
              flow=.5*side,latest_move=.2*side,latest_buy_volume=20 if side==1 else 0,
              latest_sell_volume=20 if side==-1 else 0)
    ss=scores()
    if side==-1:ss={-1:ss[1],1:ss[-1]}
    assert quality(m,ss,side)["direct_entry_ready"]
    q=quality({**m,"latest_buy_volume":0,"latest_sell_volume":0},ss,side)
    assert not q["direct_entry_ready"] and "NO_NEW_FAVORABLE_TRADE_PROXY" in q["direct_entry_blockers"]
    q=quality({**m,"price":100+2*side},ss,side)
    assert not q["direct_entry_ready"] and "MICRO_NO_CHASE" in q["direct_entry_blockers"]


@pytest.mark.parametrize("side",[1,-1])
def test_adaptive_invalidation_frozen_and_entry_budget_unchanged(side):
    from app.scanner.short_covering_long_unwinding.live_engine import structural_invalidation
    m=metrics(price=100.,low=99.8,high=100.2,invalidation_buffer=1.,fast=side,flow=.5*side)
    assert structural_invalidation(m,side)==100.-side
    a=Setup()
    ss=scores()
    if side==-1:ss={-1:ss[1],1:ss[-1]}
    step(a,m,ss,BASE)
    step(a,m,ss,BASE+1)
    assert a.state=="PRE_IMPULSE"
    assert a.invalidation==100.-side
    assert a.entry_limit==pytest.approx(a.pivot+side*2*m["unit"])
    step(a,{**m,"invalidation_buffer":.1},ss,BASE+2)
    assert a.invalidation==100.-side


@pytest.mark.parametrize("side",[1,-1])
@pytest.mark.parametrize("price",[98.,100.,101.2,104.])
def test_projection_only_direct_diagnostics_do_not_change_live_readiness(side,price):
    m=metrics(price=price,micro_high=99.8,micro_low=100.2,fast=side,
              flow=.5*side,latest_move=.2*side,latest_buy_volume=20 if side==1 else 0,
              latest_sell_volume=20 if side==-1 else 0)
    ss=scores()
    if side==-1:ss={-1:ss[1],1:ss[-1]}
    full=quality(m,ss,side)
    fast=quality(m,ss,side,include_direct=False)
    assert fast=={k:v for k,v in full.items() if k not in
                  {"direct_entry_ready","direct_entry_blockers","direct_pivot"}}


@pytest.mark.parametrize("side",[1,-1])
def test_entry_waits_for_matching_oi_without_age_gate_and_never_chases(side):
    a=Setup(); ss=scores()
    if side==-1:ss={-1:ss[1],1:ss[-1]}
    m=metrics(price=100.,high=101.,low=99.,fast=side,flow=.5*side,basis_change=.5*side)
    step(a,m,ss,BASE);step(a,m,ss,BASE+1)
    assert a.state=="PRE_IMPULSE"
    crossed={**m,"price":100+side*1.2}
    step(a,crossed,ss,BASE+2)
    assert a.state=="PRE_IMPULSE" and a.last_reason=="OI_CONFIRMATION_PENDING"
    label="SHORT_COVERING" if side==1 else "LONG_UNWINDING"
    for ns in (BASE-1,BASE+100):
        step(a,crossed,ss,BASE+3,oi={"classification":label,"source_ns":ns,"interval_start_ns":BASE-2,"price_delta":1.2*side,"delta":-10})
        assert a.state=="PRE_IMPULSE"
    late=BASE+7*3600*10**9
    step(a,crossed,ss,late,oi={"classification":label,"source_ns":BASE+2,"interval_start_ns":BASE,"price_delta":1.2*side,"delta":-10})
    assert a.state=="TRIGGERED" and a.alerts[-1]["positioning"]==label
    b=Setup();step(b,m,ss,BASE);step(b,m,ss,BASE+1)
    step(b,{**m,"price":100+side*3},ss,BASE+2,oi={"classification":label,"source_ns":BASE+2,"interval_start_ns":BASE,"price_delta":1.2*side,"delta":-10})
    assert b.state=="MISSED" and not any(e["state"]=="TRIGGERED" for e in b.alerts)


def test_oi_evidence_contract_checks_quadrant_and_causal_sequence():
    from app.scanner.short_covering_long_unwinding.oi_confirmation import confirmation
    for price,delta,label in ((2,-10,"SHORT_COVERING"),(-2,-10,"LONG_UNWINDING"),
                              (2,10,"LONG_BUILD_UP"),(-2,10,"SHORT_BUILD_UP")):
        oi={"classification":label,"price_delta":price,"delta":delta,"source_ns":BASE+2,"interval_start_ns":BASE}
        assert confirmation(oi,label,BASE+1,BASE+10)==oi
        for bad in ({"delta":0},{"price_delta":0},{"delta":-delta},
                    {"source_ns":BASE-1},{"source_ns":BASE+11},{"interval_start_ns":BASE+3},
                    {"delta":float("nan")},{"delta":True}):
            assert confirmation({**oi,**bad},label,BASE+1,BASE+10) is None
        # No maximum time difference between confirmed OI and price observation.
        assert confirmation(oi,label,BASE+1,BASE+7*3600*10**9)==oi


@pytest.mark.parametrize("side",[1,-1])
def test_confirmed_micro_entry_precedes_outer_break_and_preserves_arm_geometry(side):
    ss=scores()
    if side==-1:ss={-1:ss[1],1:ss[-1]}
    label="SHORT_COVERING" if side==1 else "LONG_UNWINDING"
    m=metrics(high=101.,low=99.,fast=side,flow=.5*side,basis_change=.5*side)
    a=Setup()
    step(a,m,ss,BASE);step(a,m,ss,BASE+1)
    assert a.state=="PRE_IMPULSE"
    outer,invalid,unit=a.pivot,a.invalidation,a.arm_unit
    micro=100+side*.1
    entry=100+side*.4
    observed={**m,"price":entry,"micro_high":micro,"micro_low":micro,
              "latest_move":.3*side,"latest_buy_volume":20 if side==1 else 0,
              "latest_sell_volume":20 if side==-1 else 0}
    proof={"classification":label,"source_ns":BASE+2,"interval_start_ns":BASE,
           "price_delta":.4*side,"delta":-10}
    def q(d):
        return quality(observed,ss,d,pivot=a.pivot,arm_unit=a.arm_unit)
    assert q(side)["direct_entry_ready"] and not q(side)["trigger_ready"]
    for missing in (UNKNOWN,{**proof,"delta":0},{**proof,"source_ns":BASE-1}):
        a.step(observed,ss,missing,BASE+2,actionable=True,readiness=q,micro_readiness=q)
        assert a.state=="PRE_IMPULSE"
    a.step(observed,ss,proof,BASE+2,actionable=False,readiness=q,micro_readiness=q)
    assert a.state=="PRE_IMPULSE"
    a.step(observed,ss,proof,BASE+2,actionable=True,readiness=q,micro_readiness=q)
    assert a.state=="TRIGGERED"
    assert a.last_reason=="MICRO_PIVOT_AND_OI_CONFIRMED"
    assert a.pivot==micro and a.invalidation==invalid
    assert side*(entry-outer)<0 and side*(entry-a.entry_limit)<=0
    assert a.alerts[-1]["oi_confirmation"]==proof
    a.step(observed,ss,proof,BASE+3,actionable=True,readiness=q,micro_readiness=q)
    assert len([e for e in a.alerts if e["state"]=="TRIGGERED"])==1
    a.step({**observed,"price":invalid-side*.1},ss,proof,BASE+4,actionable=True,readiness=q,micro_readiness=q)
    assert a.state=="INVALIDATED"
    assert a.retired_geometry[side]==(outer,invalid,unit)


@pytest.mark.parametrize("side",[1,-1])
def test_micro_entry_cannot_bypass_frozen_geometry_or_chase(side):
    ss=scores()
    if side==-1:ss={-1:ss[1],1:ss[-1]}
    m=metrics(high=101.,low=99.,fast=side,flow=.5*side,basis_change=.5*side)
    a=Setup()
    step(a,m,ss,BASE);step(a,m,ss,BASE+1)
    label="SHORT_COVERING" if side==1 else "LONG_UNWINDING"
    proof={"classification":label,"source_ns":BASE+2,"interval_start_ns":BASE,
           "price_delta":side,"delta":-10}
    observed={**m,"price":100+side*.4}
    for pivot in (a.invalidation,a.invalidation-side*.1,a.pivot,100-side*.9):
        a.step(observed,ss,proof,BASE+2,actionable=True,
               micro_readiness=lambda d:{"direct_entry_ready":True,"direct_pivot":pivot})
        assert a.state=="PRE_IMPULSE"
    a.step(observed,ss,proof,BASE+3,actionable=True,
           micro_readiness=lambda d:{"direct_entry_ready":False,"direct_pivot":100})
    assert a.state=="PRE_IMPULSE"
