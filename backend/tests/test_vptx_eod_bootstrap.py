"""Detached one-month bootstrap tests; synthetic reports, no actual network."""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.scanner import vptx_eod_bootstrap as boot
from app.scanner import vptx_eod_fetch as eod
from tests.test_vptx_daily_context import REPORT

IST=ZoneInfo("Asia/Kolkata")
TARGET=date(2026,12,10)
DATES=["2026-11-10","2026-11-11","2026-12-09"]
CONFIG={"authorized":True,"source":"nse_index_daily_archive",
        "sessions":{"2026-12-10":"2026-12-09","2026-12-11":"2026-12-10"},
        "bootstrap_sessions":DATES}


def clock(hour=7,minute=0,day=10):
    return lambda:datetime(2026,12,day,hour,minute,tzinfo=IST)


def report(_,previous):
    return REPORT.replace(b"2026-12-08",previous.isoformat().encode())


def test_bootstrap_once_and_daily_seed(tmp_path):
    path=tmp_path/boot.HISTORY_NAME
    calls=[]
    def download(config,previous):
        calls.append(previous.isoformat())
        return report(config,previous)
    result=boot.bootstrap(CONFIG,path,clock=clock(),download=download)
    assert result=={"status":"BOOTSTRAP_COMPLETE","requests":3,"sessions":3}
    assert calls==DATES
    assert boot.read_history(path)["complete"]
    assert not (tmp_path/"previous_session.json").exists()
    assert boot.bootstrap(CONFIG,path,clock=clock(),download=download)["requests"]==0
    assert boot.bootstrap(CONFIG,path,clock=clock(day=11),download=download)["status"]=="BOOTSTRAP_ALREADY_COMPLETE"
    cache=tmp_path/"previous_session.json"
    assert eod.run(CONFIG,cache,clock=clock(8,30),download=download)=="CACHE_SEEDED_FROM_BOOTSTRAP"
    assert calls==DATES
    assert eod.load_cache(cache,TARGET)["previous_session"]=="2026-12-09"
    assert eod.run(CONFIG,cache,clock=clock(8,30,11),download=download)=="CACHE_PUBLISHED"
    assert calls==DATES+["2026-12-10"]


def test_partial_checkpoint_resume_on_later_verified_day(tmp_path):
    path=tmp_path/boot.HISTORY_NAME
    calls=[]
    def fail(config,previous):
        calls.append(previous.isoformat())
        if previous.isoformat()==DATES[1]:
            raise TimeoutError("fixture")
        return report(config,previous)
    with pytest.raises(TimeoutError):
        boot.bootstrap(CONFIG,path,clock=clock(),download=fail)
    state=boot.read_history(path)
    assert not state["complete"]
    assert list(state["rows"])==DATES[:1]
    assert boot.previous_from_bootstrap(CONFIG,tmp_path/"previous_session.json",TARGET,date(2026,12,9)) is None
    def download(config,previous):
        calls.append(previous.isoformat())
        return report(config,previous)
    assert boot.bootstrap(CONFIG,path,clock=clock(day=11),download=download)["status"]=="BOOTSTRAP_COMPLETE"
    assert calls==DATES[:2]+DATES[1:]
    assert boot.read_history(path)["for_session"]==TARGET.isoformat()


@pytest.mark.parametrize("hour,minute",[(8,15),(8,30),(9,15),(15,30),(20,0)])
def test_market_and_non_bootstrap_window_never_download(tmp_path,hour,minute):
    def forbidden(*args):
        pytest.fail("outside window")
    assert boot.bootstrap(CONFIG,tmp_path/boot.HISTORY_NAME,clock=clock(hour,minute),download=forbidden)["requests"]==0
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("dates",[
    [],["2026-11-09","2026-12-09"],["2026-12-09","2026-12-09"],
    ["2026-12-09","2026-11-10"],["2026-12-08"],["2026-12-09","2026-12-10"],
])
def test_invalid_plan(dates):
    with pytest.raises(ValueError):
        boot.plan({**CONFIG,"bootstrap_sessions":dates},TARGET)


def test_full_30_day_bound_and_both_indices(tmp_path):
    dates=[(TARGET-timedelta(days=i)).isoformat() for i in range(30,0,-1)]
    path=tmp_path/boot.HISTORY_NAME
    result=boot.bootstrap({**CONFIG,"bootstrap_sessions":dates},path,clock=clock(),download=report)
    assert result["requests"]==30
    assert all(set(rows)=={"NIFTY","BANKNIFTY"} for rows in boot.read_history(path)["rows"].values())
    assert path.stat().st_size<boot.MAX_HISTORY_BYTES


def test_missing_authorization_blocks_bootstrap(tmp_path):
    assert boot.bootstrap({**CONFIG,"authorized":False},tmp_path/boot.HISTORY_NAME,clock=clock())["requests"]==0
    assert not list(tmp_path.iterdir())


def test_retirement_erases_duplicate_candles_and_preserves_one_time_fence(tmp_path):
    from app.scanner.index_daily_history import ROLLING_NAME, read_rolling
    from hashlib import sha256
    path=tmp_path/boot.HISTORY_NAME
    cache=tmp_path/"previous_session.json"
    boot.bootstrap(CONFIG,path,clock=clock(),download=report)
    before=boot.read_history(path)
    def forbidden(*args):
        pytest.fail("unexpected download")
    assert eod.run(CONFIG,cache,clock=clock(8,30),download=forbidden)=="CACHE_SEEDED_FROM_BOOTSTRAP"
    marker=boot.read_history(path)
    assert marker["retired"] is True and marker["complete"] is True
    assert marker["sessions"]==len(DATES) and "rows" not in marker
    source=sha256(eod.authorized_url(CONFIG,date(2000,1,1)).encode()).hexdigest()
    assert read_rolling(tmp_path/ROLLING_NAME,source)["rows"]==before["rows"]
    assert boot.bootstrap(CONFIG,path,clock=clock(),download=forbidden)=={
        "status":"BOOTSTRAP_ALREADY_COMPLETE","requests":0,"sessions":len(DATES)}
    assert eod.run(CONFIG,cache,clock=clock(8,30),download=forbidden)=="CACHE_REUSED"
    assert eod.run(CONFIG,cache,clock=clock(8,30,11),download=report)=="CACHE_PUBLISHED"
    rows=read_rolling(tmp_path/ROLLING_NAME,source)["rows"]
    assert "2026-11-10" not in rows
    assert set(rows)=={"2026-11-11","2026-12-09","2026-12-10"}
    assert boot.read_history(path)==marker


def test_retirement_failure_keeps_original_until_cache_reuse(tmp_path,monkeypatch):
    from app.scanner.index_daily_history import ROLLING_NAME, retire_bootstrap
    path=tmp_path/boot.HISTORY_NAME
    cache=tmp_path/"previous_session.json"
    boot.bootstrap(CONFIG,path,clock=clock(),download=report)
    original=path.read_bytes()
    assert not retire_bootstrap(CONFIG,cache,TARGET)
    assert path.read_bytes()==original
    publish=eod.publish
    def fail_marker(p,payload):
        if p==path:
            raise OSError("fixture")
        return publish(p,payload)
    monkeypatch.setattr(eod,"publish",fail_marker)
    assert eod.run(CONFIG,cache,clock=clock(8,30),download=report)=="CACHE_SEEDED_FROM_BOOTSTRAP"
    assert path.read_bytes()==original
    assert (tmp_path/ROLLING_NAME).exists()
    assert eod.load_cache(cache,TARGET)["month_context"]["sessions"]==len(DATES)
    monkeypatch.setattr(eod,"publish",publish)
    assert eod.run(CONFIG,cache,clock=clock(8,30),download=report)=="CACHE_REUSED"
    assert boot.read_history(path)["retired"] is True


def test_retirement_rejects_incomplete_rolling_handoff(tmp_path,monkeypatch):
    from app.scanner import index_daily_history as history
    path=tmp_path/boot.HISTORY_NAME
    cache=tmp_path/"previous_session.json"
    boot.bootstrap(CONFIG,path,clock=clock(),download=report)
    original=path.read_bytes()
    monkeypatch.setattr(history,"enrich",lambda config,path,payload:payload)
    assert eod.run(CONFIG,cache,clock=clock(8,30),download=report)=="CACHE_SEEDED_FROM_BOOTSTRAP"
    assert path.read_bytes()==original
    assert not (tmp_path/history.ROLLING_NAME).exists()
    assert "month_context" not in eod.load_cache(cache,TARGET)
