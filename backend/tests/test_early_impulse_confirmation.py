from dataclasses import replace
from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure
from app.scanner.early_impulse_confirmation import apply_confirmation, is_confirmed
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_alerts import alert_text

def sample():
    spot=[25000,25001,25002,25003,25004,25006,25008,25010,25012]
    f=dict(prices=spot,current_price=spot[-1],feed_ready=True,
           future_prices=[25050,25057,25065],spot_prices=[25000,25005,25012],
           cross_prices=[64000,64020])
    e=Evidence("OBSERVED",10,100,price=25065,price_delta=2,volume_status="OBSERVED",
               volume_delta=20,signed_touch_volume_proxy=20,normalized_ofi=.3,
               book_imbalance=.3,spread=.5,spread_bps=.2,basis=53)
    return f,Pressure(e,"PERSISTENT","BULLISH",2,volume_expansion=True),dict(positioning="LONG_BUILD_UP",price=25060,sequence=8)

def test_score_independence_and_delivery():
    f,p,oi=sample()
    for score in (0,74,100):
        r=apply_confirmation(dict(score=score,eligible=False,features={}),f,p,"NIFTY",oi)
        assert r["eligible"] and is_confirmed(r)
        assert EarlyImpulseSignalStore().publish(dict(r,underlying="NIFTY"),now=1)
        message=alert_text(dict(r,underlying="NIFTY"))
        assert "CONFIRMED BUY" in message and "Score" not in message and "Grade" not in message

def test_unconfirmed_evidence_rejected_even_at_score_100():
    f,p,oi=sample()
    base=dict(score=100,eligible=True,features={})
    for bad in (None,replace(p,status="BUILDING"),replace(p,volume_expansion=False),replace(p,direction="BEARISH")):
        assert not apply_confirmation(base,f,bad,"NIFTY",oi)["eligible"]
    assert not apply_confirmation(base,f,p,"NIFTY",None)["eligible"]
    assert not apply_confirmation(base,f,p,"NIFTY",dict(oi,positioning="SHORT_BUILD_UP"))["eligible"]
    assert not apply_confirmation(base,dict(f,prices=[25000+i*.1 for i in range(9)],current_price=25000.8),p,"NIFTY",oi)["eligible"]
    assert not apply_confirmation(dict(base,features={"option_confirmation":"SELL"}),f,p,"NIFTY",oi)["eligible"]

def test_distinct_spot_and_future_confirmation():
    from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
    f,p,oi=sample()
    a=apply_confirmation(dict(score=0,features={}),f,p,"NIFTY",oi)
    lifecycle=ImpulseLifecycle(confirmation_only=True)
    lifecycle.observe_spot(a["entry"])
    assert not lifecycle.evaluate(a)
    price=a["entry"]+6
    lifecycle.observe_spot(price)
    b=dict(a,entry=price,target_1=price+18,invalidation=price-12)
    assert not lifecycle.evaluate(b)
    assert lifecycle.reason=="AWAITING_DISTINCT_FUTURES"
    assert lifecycle.evaluate(dict(b,pressure_sequence=11))
