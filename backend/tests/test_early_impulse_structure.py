from datetime import date,datetime
from zoneinfo import ZoneInfo
import pytest
from app.scanner.early_impulse_structure import build_structure,ImpulseStructureReader

DAY=date(2026,12,11)
def rows(high,low):
    return {s:dict(open=low+1,high=high,low=low,close=high-1) for s in ("NIFTY","BANKNIFTY")}

def snapshots():
    daily={"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":DAY.isoformat(),
           "previous_session":"2026-12-10","indices":rows(150,110)}
    rolling={"version":1,"source_id":"a"*64,"for_session":DAY.isoformat(),
             "rows":{"2026-11-30":rows(200,100),"2026-12-04":rows(180,120),
                     "2026-12-10":daily["indices"]}}
    return daily,rolling

def test_only_completed_prior_week_and_session():
    d,r=snapshots()
    s=build_structure(d,r,DAY)
    assert s["weekly_observations"]==2
    assert s["indices"]["NIFTY"]==dict(previous_high=150,previous_low=110,weekly_high=200,weekly_low=100)
    r["rows"]["2026-12-11"]=rows(900,10)
    with pytest.raises(ValueError):
        build_structure(d,r,DAY)

def test_mismatched_daily_and_rolling_fails():
    d,r=snapshots()
    r["rows"]["2026-12-10"]=rows(151,110)
    with pytest.raises(ValueError):
        build_structure(d,r,DAY)

def test_reader_once_per_session_including_missing_cache():
    calls=[]
    reader=ImpulseStructureReader(loader=lambda path,day:calls.append(day))
    ns=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
    for _ in range(5):
        assert reader.snapshot_for(ns) is None
    assert calls==[DAY]
