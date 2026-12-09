"""Shared EOD context is computed once, consumed read-only and optional."""
from datetime import date, datetime
from zoneinfo import ZoneInfo

from app.scanner import common_daily_context as common
from app.scanner.vptx_daily_context import DailyContextReader, load_cache
from app.scanner import vptx_eod_bootstrap as boot
from app.scanner import vptx_eod_fetch as eod
from tests.test_vptx_eod_bootstrap import CONFIG, TARGET, DATES, clock, report


def test_rolling_month_and_common_consumers(tmp_path,monkeypatch):
    history=tmp_path/boot.HISTORY_NAME
    cache=tmp_path/"previous_session.json"
    assert boot.bootstrap(CONFIG,history,clock=clock(),download=report)["status"]=="BOOTSTRAP_COMPLETE"
    assert eod.run(CONFIG,cache,clock=clock(8,30),download=report)=="CACHE_SEEDED_FROM_BOOTSTRAP"
    data=load_cache(cache,TARGET)
    month=data["month_context"]
    assert month["sessions"]==len(DATES)
    assert month["last_session"]=="2026-12-09"
    assert month["coverage"]=="OBSERVED_SESSIONS_ONLY"
    calls=[]
    def loader(path,day):
        calls.append(day)
        return load_cache(path,day)
    monkeypatch.setattr(common,"_reader",DailyContextReader(cache,loader=loader))
    monkeypatch.setenv("INDEX_DAILY_CONTEXT","1")
    now=int(datetime(2026,12,10,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1000)
    views=[common.optional_status_context(now)["daily_index_context"] for _ in range(6)]
    assert all(view==views[0] for view in views)
    assert len(calls)==1
    views[0]["indices"]["NIFTY"]["close"]=0
    assert common.shared_context(now)["indices"]["NIFTY"]["close"]>0
    assert eod.run(CONFIG,cache,clock=clock(8,30,11),download=report)=="CACHE_PUBLISHED"
    nextday=load_cache(cache,date(2026,12,11))
    assert nextday["month_context"]["first_session"]=="2026-11-11"
    assert nextday["month_context"]["last_session"]=="2026-12-10"
    assert nextday["month_context"]["sessions"]==3


def test_invalid_month_preserves_daily_levels(tmp_path):
    cache=tmp_path/"previous_session.json"
    data=eod.parse_report(report(CONFIG,date(2026,12,9)),date(2026,12,9),TARGET)
    data["month_context"]={"coverage":"OBSERVED_SESSIONS_ONLY","sessions":999}
    eod.publish(cache,data)
    loaded=load_cache(cache,TARGET)
    assert loaded is not None
    assert "month_context" not in loaded


def test_missing_and_disabled_context_are_neutral(tmp_path,monkeypatch):
    monkeypatch.setattr(common,"_reader",DailyContextReader(tmp_path/"missing.json"))
    monkeypatch.delenv("INDEX_DAILY_CONTEXT",raising=False)
    assert common.optional_status_context()=={}
    monkeypatch.setenv("INDEX_DAILY_CONTEXT","1")
    assert common.optional_status_context()["daily_index_context"]=={"quality":"UNAVAILABLE"}


def test_symlink_and_fifo_cache_are_not_read(tmp_path):
    import os
    fifo=tmp_path/"fifo"
    os.mkfifo(fifo)
    assert load_cache(fifo,TARGET) is None
    link=tmp_path/"link"
    link.symlink_to(fifo)
    assert load_cache(link,TARGET) is None
