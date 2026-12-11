from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo
from app.scanner.iv_skew_flip.futures_context import FuturesPositioningContext, directional_alignment

START=int(datetime(2026,12,11,10,0,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
NS=10**9


def update(engine,offset,price,oi,spot,*,token="101",symbol="NIFTY",expiry="2026-12-29",lag=0):
    stamp=START+offset*NS
    return engine.update(underlying=symbol,token=token,expiry=expiry,
        quote={"underlying":symbol,"expiry":expiry,"timestamp_ns":stamp,"price":price,"oi":oi},
        spot=SimpleNamespace(price=spot,timestamp_ns=stamp),
        now_ns=stamp+lag*NS)


def test_positioning_and_basis_observed_on_oi_change_even_when_delayed():
    engine=FuturesPositioningContext()
    assert update(engine,0,25010,1000,25000)["status"]=="WARMING"
    context=update(engine,5,25020,900,25005,lag=10)
    assert context["positioning"]=="SHORT_COVERING"
    assert context["basis_change_points"]==5
    assert directional_alignment(context,"BULLISH")["label"]=="ALIGNED"
    assert directional_alignment(context,"BEARISH")["label"]=="OPPOSED"
    assert not directional_alignment(context,"BULLISH")["signals_allowed"]
    repeat=update(engine,6,25021,900,25006)
    assert repeat["status"]=="OI_UNCHANGED_SINCE_OBSERVATION"
    assert repeat["evidence"]==context["evidence"]


def test_all_four_positioning_quadrants():
    for price,oi,label in [(25020,1100,"LONG_BUILD_UP"),(25020,900,"SHORT_COVERING"),
                            (25000,1100,"SHORT_BUILD_UP"),(25000,900,"LONG_UNWINDING")]:
        engine=FuturesPositioningContext()
        update(engine,0,25010,1000,25000)
        assert update(engine,5,price,oi,25000)["positioning"]==label


def test_rollover_regression_missing_oi_and_index_isolation():
    engine=FuturesPositioningContext()
    update(engine,0,25010,1000,25000)
    update(engine,5,25020,900,25005)
    assert update(engine,4,25019,800,25005)["status"]=="FUTURE_SOURCE_ORDER_REGRESSION"
    assert update(engine,6,25021,900,25005,symbol="BANKNIFTY")["status"]=="WARMING"
    assert update(engine,7,25021,900,25005,token="202")["status"]=="WARMING"
    assert update(engine,8,25021,None,25005,token="202")["status"]=="FUTURES_OI_UNAVAILABLE"
    assert update(engine,9,25021,800,25005,token="202")["status"]=="WARMING"
