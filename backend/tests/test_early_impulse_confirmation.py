from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo
from app.scanner.early_impulse_structure import validate_structure

SESSION="2026-12-11"
SOURCE_NS=int(datetime(2026,12,11,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)

def structure():
    row={"previous_high":25100,"previous_low":24900,"weekly_high":25200,"weekly_low":24800}
    return validate_structure({"contract":"impulse-prior-structure-v1","source":"NSE_AUTHORIZED_EOD",
        "for_session":SESSION,"previous_session":"2026-12-10","weekly_first_session":"2026-11-30",
        "weekly_last_session":"2026-12-04","weekly_observations":5,"indices":{"NIFTY":row,"BANKNIFTY":dict(row)}})

from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure
from app.scanner.early_impulse_confirmation import apply_confirmation, is_confirmed
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_alerts import alert_text

def evaluate_confirmation(*args,**kwargs):
    kwargs.setdefault("structure",structure())
    kwargs.setdefault("session",SESSION)
    return apply_confirmation(*args,**kwargs)

def sample():
    spot=[25000,25001,25002,25003,25004,25006,25008,25010,25012]
    f=dict(prices=spot,current_price=spot[-1],feed_ready=True,
           future_prices=[25050,25057,25065],spot_prices=[25000,25005,25012],
           cross_prices=[64000,64020])
    e=Evidence("OBSERVED",10,SOURCE_NS,price=25065,price_delta=2,volume_status="OBSERVED",
               volume_delta=20,signed_touch_volume_proxy=20,normalized_ofi=.3,
               book_imbalance=.3,spread=.5,spread_bps=.2,basis=53)
    return f,Pressure(e,"PERSISTENT","BULLISH",2,volume_expansion=True),dict(positioning="LONG_BUILD_UP",price=25060,sequence=8)

def test_score_independence_and_delivery():
    f,p,oi=sample()
    for score in (0,74,100):
        r=evaluate_confirmation(dict(score=score,eligible=False,features={}),f,p,"NIFTY",oi)
        assert r["eligible"] and is_confirmed(r)
        assert EarlyImpulseSignalStore(confirmation_only=True).publish(dict(r,underlying="NIFTY"),now=1)
        message=alert_text(dict(r,underlying="NIFTY"))
        assert "CONFIRMED BUY" in message and "Score" not in message and "Grade" not in message

def test_unconfirmed_evidence_rejected_even_at_score_100():
    f,p,oi=sample()
    base=dict(score=100,eligible=True,features={})
    for bad in (None,replace(p,status="BUILDING"),replace(p,volume_expansion=False),replace(p,direction="BEARISH")):
        assert not evaluate_confirmation(base,f,bad,"NIFTY",oi)["eligible"]
    assert not evaluate_confirmation(base,f,p,"NIFTY",None)["eligible"]
    assert not evaluate_confirmation(base,f,p,"NIFTY",dict(oi,positioning="SHORT_BUILD_UP"))["eligible"]
    assert not evaluate_confirmation(base,dict(f,prices=[25000+i*.1 for i in range(9)],current_price=25000.8),p,"NIFTY",oi)["eligible"]
    assert not evaluate_confirmation(dict(base,features={"option_confirmation":"SELL"}),f,p,"NIFTY",oi)["eligible"]

def test_distinct_spot_and_future_confirmation():
    from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
    f,p,oi=sample()
    a=evaluate_confirmation(dict(score=0,features={}),f,p,"NIFTY",oi)
    lifecycle=ImpulseLifecycle(confirmation_only=True)
    lifecycle.observe_spot(a["entry"])
    assert not lifecycle.evaluate(a)
    price=a["entry"]+6
    lifecycle.observe_spot(price)
    b=dict(a,entry=price,target_1=price+18,invalidation=price-12)
    assert not lifecycle.evaluate(b)
    assert lifecycle.reason=="AWAITING_DISTINCT_FUTURES"
    assert lifecycle.evaluate(dict(b,pressure_sequence=11))

def test_prior_structure_required_and_target_room():
    f,p,oi=sample()
    base=dict(score=100,eligible=True,features={})
    assert not evaluate_confirmation(base,f,p,"NIFTY",oi,structure=None)["eligible"]
    assert not evaluate_confirmation(base,f,p,"NIFTY",oi,session="2026-12-14")["eligible"]
    nearby=structure()
    nearby["indices"]["NIFTY"]["previous_high"]=25015
    r=evaluate_confirmation(base,f,p,"NIFTY",oi,structure=nearby)
    assert r["confirmation_gates"]["prior_structure"] and not r["confirmation_gates"]["target_room"]
    assert r["prior_structure_evidence"]["room_points"]==3 and not r["eligible"]

def test_banknifty_sell_requires_mirrored_futures_and_support_room():
    spot=[64024,64022,64020,64018,64016,64012,64008,64004,64000]
    f=dict(prices=spot,current_price=spot[-1],feed_ready=True,
           future_prices=[64100,64089,64075],spot_prices=[64024,64012,64000],
           cross_prices=[25900,25890])
    e=Evidence("OBSERVED",10,SOURCE_NS,price=64075,price_delta=-2,
               volume_status="OBSERVED",volume_delta=20,signed_touch_volume_proxy=-20,
               normalized_ofi=-.3,book_imbalance=-.3,spread=.5,spread_bps=.1,basis=75)
    p=Pressure(e,"PERSISTENT","BEARISH",2,volume_expansion=True)
    oi=dict(positioning="SHORT_BUILD_UP",price=64080,sequence=8)
    context=structure()
    context["indices"]["BANKNIFTY"]=dict(previous_high=64500,previous_low=63800,
                                         weekly_high=65000,weekly_low=63500)
    result=evaluate_confirmation(dict(score=0,eligible=False,features={}),f,p,"BANKNIFTY",oi,structure=context)
    assert result["eligible"] and result["direction"]=="SELL" and is_confirmed(result)
    assert result["entry"]==64000 and result["invalidation"]==64024 and result["target_1"]==63964
    assert "CONFIRMED SELL" in alert_text(dict(result,underlying="BANKNIFTY"))
    context["indices"]["BANKNIFTY"]["previous_low"]=63995
    blocked=evaluate_confirmation(dict(score=100,eligible=True,features={}),f,p,"BANKNIFTY",oi,structure=context)
    assert not blocked["eligible"] and not blocked["confirmation_gates"]["target_room"]

def test_micro_target_geometry_cannot_bypass_store_or_formatter():
    import pytest
    f,p,oi=sample()
    valid=evaluate_confirmation(dict(score=100,features={}),f,p,"NIFTY",oi)
    assert is_confirmed(valid)
    for distance in (.95,1.4,2.2,4.0,5.05):
        forged=dict(valid,underlying="NIFTY",invalidation=valid["entry"]-distance,
                    target_1=valid["entry"]+distance)
        assert not is_confirmed(forged)
        with pytest.raises(ValueError):
            EarlyImpulseSignalStore(confirmation_only=True).publish(forged,now=1)
        with pytest.raises(ValueError):
            alert_text(forged)


def test_sideways_local_breakout_does_not_qualify_even_with_strong_flow():
    f,p,oi=sample()
    prices=[25000,25004,25008,25012,25016,25018,25014,25010,25006,25002,25004,25006,25008,25010,25012]
    result=evaluate_confirmation(dict(score=100,eligible=True,features={}),
        dict(f,prices=prices,current_price=prices[-1]),p,"NIFTY",oi)
    assert not result["eligible"]
    assert not result["confirmation_gates"]["structure"]
    assert result["regime_evidence"]["state"]=="SIDEWAYS"


def test_range_escape_requires_two_distinct_prices_not_duplicate_ticks():
    from app.scanner.early_impulse_confirmation import directional_regime
    prior=[25000,25002,25000,25002,25000,25001,25002,25003,25004]
    one=directional_regime(prior+[25014]*12,1,10.)
    assert one["state"]=="BREAKOUT_UNCONFIRMED" and not one["accepted"]
    assert one["first_clearance_points"]==1.0
    two=directional_regime(prior+[25011,25014],1,10.)
    assert two["accepted"] and two["state"] in ("TRENDING","RANGE_EXPANSION")
    mirrored=directional_regime([64000-2*(x-25000) for x in prior+[25011,25014]],-1,20.)
    assert mirrored["accepted"]
    assert not directional_regime([64000-2*(x-25000) for x in prior+[25014]*12],-1,20.)["accepted"]


def test_explicit_live_confirmation_policy_cannot_be_downgraded_by_legacy_env(monkeypatch):
    from app.scanner.early_impulse_auto_runtime import EarlyImpulseAutoRuntime
    monkeypatch.setenv("EARLY_IMPULSE_CONFIRMATION_ONLY","0")
    monkeypatch.setenv("EARLY_IMPULSE_EARLY_WARNINGS","1")
    runtime=EarlyImpulseAutoRuntime(object(),confirmation_only=True)
    assert runtime._structure_reader is not None
    for adapter in runtime.adapters.values():
        assert adapter._confirmation_only is True
        assert adapter._early_warnings is False
        assert adapter.signal_runner._confirmation_only is True
        assert adapter.signal_runner.store.confirmation_only is True


def test_major_support_buy_requires_oi_and_directional_book_release():
    f,p,oi=sample()
    prices=[25040,25038,25036,25034,25030,25010,25007,25004,25000,25003,25006,25009,25012]
    f=dict(f,prices=prices,current_price=prices[-1])
    context=structure()
    context["indices"]["NIFTY"]["previous_low"]=25000
    p=replace(p,evidence=replace(p.evidence,microprice_displacement=.1),
              flow_ema=.3,refill_support="BULLISH")
    base=dict(score=None,features={})
    r=evaluate_confirmation(base,f,p,"NIFTY",oi,structure=context)
    assert r["eligible"] and r["setup_kind"]=="MAJOR_LEVEL_REVERSAL"
    assert not r["regime_evidence"]["accepted"]
    assert r["invalidation"]==25000 and r["target_1"]==25030
    assert r["futures_confirmation_evidence"]["positioning"]=="LONG_BUILD_UP"
    for bad in (replace(p,refill_support=None),replace(p,flow_ema=-.3),
                replace(p,evidence=replace(p.evidence,microprice_displacement=-.1)),
                replace(p,absorption_proxy="BEARISH"),replace(p,exhaustion_proxy="BULLISH")):
        assert not evaluate_confirmation(base,f,bad,"NIFTY",oi,structure=context)["eligible"]
    for bad in (None,dict(oi,positioning="SHORT_BUILD_UP"),dict(oi,sequence=11)):
        assert not evaluate_confirmation(base,f,p,"NIFTY",bad,structure=context)["eligible"]
    context["indices"]["NIFTY"]["previous_low"]=24900
    assert not evaluate_confirmation(base,f,p,"NIFTY",oi,structure=context)["eligible"]


def test_major_resistance_sell_mirrors_support_and_rejects_nearby_target():
    f,p,oi=sample()
    prices=[64000-2*(x-25000) for x in
            [25040,25038,25036,25034,25030,25010,25007,25004,25000,25003,25006,25009,25012]]
    f=dict(f,prices=prices,current_price=prices[-1],
           future_prices=[64100,64089,64075],spot_prices=[64024,64012,64000],
           cross_prices=[25900,25890])
    e=replace(p.evidence,price=64075,price_delta=-2,signed_touch_volume_proxy=-20,
              normalized_ofi=-.3,book_imbalance=-.3,microprice_displacement=-.1,basis=75)
    p=replace(p,evidence=e,direction="BEARISH",flow_ema=-.3,refill_support="BEARISH")
    oi=dict(positioning="LONG_UNWINDING",price=64080,sequence=8)
    context=structure()
    context["indices"]["BANKNIFTY"]=dict(previous_high=64000,previous_low=63800,
                                           weekly_high=65000,weekly_low=63500)
    r=evaluate_confirmation(dict(score=None,features={}),f,p,"BANKNIFTY",oi,structure=context)
    assert r["eligible"] and r["setup_kind"]=="MAJOR_LEVEL_REVERSAL"
    assert r["invalidation"]==64000 and r["target_1"]==63940
    context["indices"]["BANKNIFTY"]["previous_low"]=63970
    blocked=evaluate_confirmation(dict(score=None,features={}),f,p,"BANKNIFTY",oi,structure=context)
    assert not blocked["eligible"] and not blocked["confirmation_gates"]["target_room"]


def test_directional_flow_conflicts_block_both_paths_even_with_positive_current_ofi():
    f,p,oi=sample()
    base=dict(score=None,features={})
    assert evaluate_confirmation(base,f,p,"NIFTY",oi)["eligible"]
    for bad,reason in (
        (replace(p,flow_ema=-.1),"FLOW_EMA"),
        (replace(p,touch_volume_bias=-.1),"TOUCH_VOLUME_BIAS"),
        (replace(p,evidence=replace(p.evidence,microprice_displacement=-.1)),"MICROPRICE"),
        (replace(p,exhaustion_proxy="BULLISH"),"DIRECTIONAL_EXHAUSTION"),
        (replace(p,absorption_proxy="BEARISH"),"OPPOSING_ABSORPTION"),
    ):
        r=evaluate_confirmation(base,f,bad,"NIFTY",oi)
        assert not r["eligible"] and not r["confirmation_gates"]["pressure"]
        assert reason in r["futures_release_quality"]["conflicts"]
    # A decelerating but still supportive flow must not be mistaken for exhaustion.
    assert evaluate_confirmation(base,f,replace(p,flow_ema=.3,flow_acceleration=-.02),
                                 "NIFTY",oi)["eligible"]


def test_extended_range_breakout_cannot_chase_large_jump():
    from app.scanner.early_impulse_confirmation import directional_regime
    prior=[25000,25001,25002,25003,25004,25005,25006,25007]
    normal=directional_regime(prior+[25010,25014],1,10.)
    assert normal["accepted"] and normal["no_chase"]
    late=directional_regime(prior+[25010,25026],1,10.)
    assert late["state"]=="EXTENDED_BREAKOUT" and not late["accepted"]
    mirror=directional_regime([64000-2*(x-25000) for x in prior+[25010,25026]],-1,20.)
    assert mirror["state"]=="EXTENDED_BREAKOUT" and not mirror["accepted"]


def test_sell_pressure_quality_is_directional_not_absolute():
    from app.scanner.early_impulse_confirmation import futures_release_quality
    _,p,_=sample()
    bearish=replace(p,direction="BEARISH",flow_ema=-.3,touch_volume_bias=-.2,
                    evidence=replace(p.evidence,microprice_displacement=-.1))
    assert futures_release_quality(bearish,-1)["accepted"]
    assert not futures_release_quality(replace(bearish,flow_ema=.2),-1)["accepted"]
    assert not futures_release_quality(replace(bearish,exhaustion_proxy="BEARISH"),-1)["accepted"]


def test_release_that_moves_too_far_while_awaiting_confirmation_resets():
    from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
    from app.scanner.early_impulse_publication_state import export_lifecycle_state,restore_lifecycle_state
    f,p,oi=sample()
    first=evaluate_confirmation(dict(score=None,features={}),f,p,"NIFTY",oi)
    assert first["eligible"]
    life=ImpulseLifecycle(confirmation_only=True)
    life.bind("SPOT")
    life.observe_spot(first["entry"])
    assert not life.evaluate(first)
    price=first["entry"]+11
    late=dict(first,entry=price,invalidation=price-12,target_1=price+18,pressure_sequence=11)
    life.observe_spot(price)
    assert not life.evaluate(late)
    assert life.reason=="RELEASE_EXTENDED_RESET" and life.candidate is None
    recovered=restore_lifecycle_state(export_lifecycle_state(life),expected_identity="SPOT",confirmation_only=True)
    assert recovered.reason=="RELEASE_EXTENDED_RESET"
    assert not recovered.evaluate(late)
    assert recovered.reason=="AWAITING_DIRECTION_CONFIRMATION"
    assert not recovered.evaluate(late)
    assert recovered.reason=="AWAITING_DISTINCT_SPOT"


def test_release_with_small_progress_and_new_futures_sequence_can_enter():
    from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
    f,p,oi=sample()
    first=evaluate_confirmation(dict(score=None,features={}),f,p,"NIFTY",oi)
    life=ImpulseLifecycle(confirmation_only=True)
    life.observe_spot(first["entry"])
    assert not life.evaluate(first)
    price=first["entry"]+5
    life.observe_spot(price)
    next_result=dict(first,entry=price,invalidation=price-12,target_1=price+18)
    assert not life.evaluate(next_result)
    assert life.reason=="AWAITING_DISTINCT_FUTURES"
    assert life.evaluate(dict(next_result,pressure_sequence=11))


def test_professional_volume_dominance_cross_and_oi_thresholds():
    f,p,oi=sample()
    base=dict(score=None,features={})
    # Weak 5% touch-volume dominance (5/100) must fail the volume gate.
    weak_vol=replace(p,evidence=replace(p.evidence,volume_delta=100,signed_touch_volume_proxy=5))
    r_vol=evaluate_confirmation(base,f,weak_vol,"NIFTY",oi)
    assert not r_vol["eligible"] and not r_vol["confirmation_gates"]["volume"]

    # Peer cross index falling by -0.5*noise against BUY must fail the cross gate.
    r_cross=evaluate_confirmation(base,dict(f,cross_prices=[64000,63980]),p,"NIFTY",oi)
    assert not r_cross["eligible"] and not r_cross["confirmation_gates"]["cross"]

    # Stale OI snapshot whose reference price is >0.5*noise above current futures must fail oi gate.
    stale_oi=dict(oi,price=p.evidence.price+7.0)
    r_oi=evaluate_confirmation(base,f,p,"NIFTY",stale_oi)
    assert not r_oi["eligible"] and not r_oi["confirmation_gates"]["oi"]
