"""Previous-session isolation and validation tests; no network calls."""
from datetime import date, datetime
import json
from zoneinfo import ZoneInfo

import pytest

from app.scanner.vptx_daily_context import DailyContextReader, context, load_cache
from app.scanner.vptx_eod_fetch import parse_report, run

IST=ZoneInfo("Asia/Kolkata")
TRADING=date(2026,12,9)
PREVIOUS=date(2026,12,8)
REPORT=b"Index Name,Date,Open,High,Low,Close\nNIFTY 50,2026-12-08,25000,25100,24900,25050\nNIFTY BANK,2026-12-08,58000,58200,57800,58100\n"
CONFIG={"authorized":True,"sessions":{"2026-12-09":"2026-12-08"}}


def clock(hour,minute=0):
    return datetime(2026,12,9,hour,minute,tzinfo=IST)


def test_single_successful_fetch_and_restart_reuse(tmp_path):
    calls=[]
    path=tmp_path/"previous_session.json"
    def fetch(config,previous):
        calls.append(previous)
        return REPORT
    args={"clock":lambda:clock(8,30),"download":fetch}
    assert run(CONFIG,path,**args)=="CACHE_PUBLISHED"
    assert run(CONFIG,path,**args)=="CACHE_REUSED"
    assert calls==[PREVIOUS]
    assert load_cache(path,TRADING)["previous_session"]=="2026-12-08"
    assert not load_cache(path,date(2026,12,10))


@pytest.mark.parametrize("hour,minute",[(9,0),(9,15),(15,30),(8,29)])
def test_no_request_outside_preopen(tmp_path,hour,minute):
    def forbidden(*args):
        pytest.fail("unexpected network request")
    assert run(CONFIG,tmp_path/"cache",clock=lambda:clock(hour,minute),download=forbidden)=="OUTSIDE_FETCH_WINDOW"


def test_no_request_without_session_or_authorization(tmp_path):
    def forbidden(*args):
        pytest.fail("unexpected network request")
    args={"clock":lambda:clock(8,30),"download":forbidden}
    path=tmp_path/"cache"
    assert run({},path,**args)=="NO_VERIFIED_SESSION"
    assert run({**CONFIG,"authorized":False},path,**args)=="AUTHORIZATION_UNCONFIGURED"


@pytest.mark.parametrize("bad",[
    REPORT.replace(b"2026-12-08",b"2026-12-07"),
    REPORT.replace(b"25100",b"24800"),
    REPORT.replace(b"25100",b"nan"),
    REPORT.splitlines(keepends=True)[0]+REPORT.splitlines(keepends=True)[1],
    REPORT+REPORT.splitlines(keepends=True)[1],
])
def test_invalid_reports_never_publish(tmp_path,bad):
    path=tmp_path/"cache"
    with pytest.raises(ValueError):
        run(CONFIG,path,clock=lambda:clock(8,30),download=lambda *_:bad)
    assert not path.exists()


def test_window_closes_during_fetch(tmp_path):
    times=iter([clock(8,59),clock(8,59),clock(9,0)])
    path=tmp_path/"cache"
    assert run(CONFIG,path,clock=lambda:next(times),download=lambda *_:REPORT)=="WINDOW_CLOSED"
    assert not path.exists()


def test_corrupt_cache_and_spot_projection(tmp_path):
    path=tmp_path/"cache"
    path.write_text("{invalid")
    assert load_cache(path,TRADING) is None
    snapshot=parse_report(REPORT,PREVIOUS,TRADING)
    assert context(snapshot,"NIFTY",24950)["distance_from_low"]==50
    assert context(snapshot,"NIFTY",24950)["range_position"]==.25
    assert context(snapshot,"NIFTY",24800)["range_position"]==-.5
    assert context(snapshot,"NIFTY",None)["quality"]=="SPOT_UNAVAILABLE"
    assert context(None,"NIFTY",24950)["quality"]=="UNAVAILABLE"


def test_read_once_per_day_and_never_use_yesterday_spot(tmp_path):
    calls=[]
    snapshot=parse_report(REPORT,PREVIOUS,TRADING)
    def loader(path,day):
        calls.append(day)
        return snapshot if day==TRADING else None
    reader=DailyContextReader(tmp_path/"cache",loader=loader)
    pre=int(clock(8,30).timestamp()*1000)
    now=int(clock(9,15).timestamp()*1000)
    spot={"timestamp_ns":now*1_000_000,"price":24950}
    assert reader.view(pre,"NIFTY",spot)["quality"]=="UNAVAILABLE"
    assert not calls
    for _ in range(100):
        assert reader.view(now,"NIFTY",spot)["distance_from_low"]==50
        reader.view(now,"BANKNIFTY",{**spot,"price":58000})
    assert calls==[TRADING]
    assert reader.view(now,"NIFTY",{**spot,"timestamp_ns":spot["timestamp_ns"]-86400*10**9})["quality"]=="SPOT_SESSION_UNVERIFIED"
    assert reader.view(now+86400*1000,"NIFTY",spot)["quality"]=="UNAVAILABLE"
    assert len(calls)==2


def test_missing_cache_is_not_retried_per_cycle(tmp_path):
    calls=[]
    def loader(*args):
        calls.append(args)
        return None
    reader=DailyContextReader(tmp_path/"cache",loader=loader)
    now=int(clock(9,15).timestamp()*1000)
    for _ in range(100):
        assert reader.view(now,"NIFTY",None)["quality"]=="UNAVAILABLE"
    assert len(calls)==1
