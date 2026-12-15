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

def test_reader_missing_cache_does_not_poll_within_retry_interval():
    calls=[]
    reader=ImpulseStructureReader(loader=lambda path,day:calls.append(day))
    ns=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
    for _ in range(5):
        assert reader.snapshot_for(ns) is None
    assert calls==[DAY]


def test_missing_structure_recovers_once_and_never_reloads_valid_snapshot():
    calls=[]
    daily,rolling=snapshots()
    expected=build_structure(daily,rolling,DAY)
    def loader(path,day):
        calls.append(day)
        return None if len(calls)==1 else expected
    reader=ImpulseStructureReader(loader=loader)
    ns=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
    assert reader.snapshot_for(ns) is None
    assert reader.snapshot_for(ns+59_000_000_000) is None
    assert reader.snapshot_for(ns+60_000_000_000)==expected
    assert reader.snapshot_for(ns+600_000_000_000)==expected
    assert calls==[DAY,DAY]


def test_missing_structure_never_carries_prior_session_snapshot():
    calls=[]
    daily,rolling=snapshots()
    expected=build_structure(daily,rolling,DAY)
    def loader(path,day):
        calls.append(day)
        return expected if day==DAY else None
    reader=ImpulseStructureReader(loader=loader)
    ns=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
    assert reader.snapshot_for(ns)==expected
    before=int(datetime(2026,12,14,8,59,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
    assert reader.snapshot_for(before) is None
    assert calls==[DAY]
    assert reader.snapshot_for(before+60_000_000_000) is None
    assert calls==[DAY,date(2026,12,14)]
