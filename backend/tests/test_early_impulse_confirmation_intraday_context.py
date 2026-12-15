"""Observed intraday context fixtures; no simulated fills or live claims."""
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo
from app.scanner.early_impulse_intraday_context import IntradayContext, MINUTE_NS

BASE=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
def quote(minute,price,volume=None,second=0,received=None):
    ns=BASE+minute*MINUTE_NS+second*1_000_000_000
    return SimpleNamespace(exchange_timestamp_ns=ns,received_at_monotonic_ns=received or ns,
                           ltp=price,volume=volume)

def test_vwap_uses_only_observed_volume_increments_and_no_reset_jump():
    c=IntradayContext()
    for minute,price,volume in [(0,100,1000),(1,110,1020),(2,120,1030),
                                (3,130,5),(4,140,15)]:
        c.observe("future",quote(minute,price,volume))
    v=c.snapshot(BASE+5*MINUTE_NS)["futures_vwap_proxy"]
    assert v["observed_volume_increment"]==40
    assert v["value"]==(110*20+120*10+140*10)/40
    assert v["volume_segments"]==2
    c.observe("future",quote(2,999,9999,received=BASE+6*MINUTE_NS))
    assert c.snapshot(BASE+6*MINUTE_NS)["futures_vwap_proxy"]==v

def test_bollinger_uses_completed_consecutive_minutes_not_live_candle():
    c=IntradayContext()
    for minute in range(22):
        c.observe("spot",quote(minute,100 if minute<20 else 120 if minute==20 else 999))
    r=c.snapshot(BASE+22*MINUTE_NS)
    assert r["observed_closed_minutes"]==21
    assert r["bollinger"]["expanding"] and r["bollinger"]["middle"]==101
    assert r["opening_range"]["high"]==100
    assert r["recent_swing_range"]["high"]==120
    assert len(c.closed)==21

def test_missing_opening_minute_and_bollinger_gap_remain_unavailable():
    c=IntradayContext()
    for minute in range(22):
        if minute!=7:
            c.observe("spot",quote(minute,100+minute))
    r=c.snapshot(BASE+22*MINUTE_NS)
    assert r["opening_range"] is None and r["bollinger"] is None
    c.observe("spot",quote(1440,200))
    assert c.snapshot(BASE+1441*MINUTE_NS)["observed_closed_minutes"]==0
    c.observe("spot",quote(21,999,received=BASE+1442*MINUTE_NS))
    assert c.snapshot(BASE+1442*MINUTE_NS)["session"]=="2026-12-12"
    c.reset()
    assert c.snapshot(BASE+1442*MINUTE_NS)["state"]=="UNAVAILABLE"

def test_missing_volume_reseeds_and_opening_range_requires_completion():
    c=IntradayContext()
    for minute in range(15):
        c.observe("spot",quote(minute,100+minute))
    assert c.snapshot(BASE+15*MINUTE_NS)["opening_range"] is None
    c.observe("spot",quote(15,1000))
    assert c.snapshot(BASE+16*MINUTE_NS)["opening_range"]["high"]==114
    for minute,volume in [(15,100),(16,None),(17,1000),(18,1010)]:
        c.observe("future",quote(minute,200,volume))
    assert c.snapshot(BASE+19*MINUTE_NS)["futures_vwap_proxy"]["observed_volume_increment"]==10
