"""Activation preflight and duplicate invocation isolation; no real network."""
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from app.scanner import vptx_eod_fetch as eod
from tests.test_vptx_daily_context import REPORT, CONFIG, TRADING


def test_preflight_no_network_no_write_no_credentials(tmp_path,monkeypatch):
    def forbidden(*args,**kwargs):
        pytest.fail("preflight must not open a network connection")
    monkeypatch.setattr(eod,"build_opener",forbidden)
    path=tmp_path/"cache.json"
    config={**CONFIG,"authorized_host":"licensed.example.net",
            "url_template":"https://licensed.example.net/data/{date}.csv",
            "bearer_token":"private-fixture-token"}
    r=eod.preflight(config,TRADING,path)
    assert r["status"]=="CONFIG_VALID"
    assert r["network_requests"]==0
    assert r["provider_verified"] is False
    assert r["cache_ready"] is False
    assert "private-fixture-token" not in str(r)
    assert "licensed.example.net" not in str(r)
    assert not list(tmp_path.iterdir())
    assert eod.preflight({},TRADING,path)["status"]=="NO_VERIFIED_SESSION"
    assert eod.preflight({**config,"authorized":False},TRADING,path)["status"]=="AUTHORIZATION_UNCONFIGURED"
    assert eod.preflight({**config,"authorized_host":"provider.example",
        "url_template":"https://provider.example/{date}.csv"},TRADING,path)["status"]=="PLACEHOLDER_ENDPOINT"
    with pytest.raises(ValueError):
        eod.preflight({**config,"bearer_token":"a\nb"},TRADING,path)


def test_preflight_matching_cache_only(tmp_path):
    config={**CONFIG,"authorized_host":"licensed.example.net",
            "url_template":"https://licensed.example.net/{date}.csv"}
    path=tmp_path/"cache.json"
    eod.publish(path,eod.parse_report(REPORT,date(2026,12,8),TRADING))
    assert eod.preflight(config,TRADING,path)["cache_ready"]
    other={**config,"sessions":{"2026-12-09":"2026-12-07"}}
    assert not eod.preflight(other,TRADING,path)["cache_ready"]


def test_parallel_invocation_is_nonblocking_and_does_not_download(tmp_path):
    path=tmp_path/"cache.json"
    clock=lambda:datetime(2026,12,9,8,30,tzinfo=ZoneInfo("Asia/Kolkata"))
    calls=[]
    def forbidden(*args):
        pytest.fail("second invocation must not download")
    def download(*args):
        calls.append(1)
        assert eod.run(CONFIG,path,clock=clock,download=forbidden)=="FETCH_ALREADY_RUNNING"
        return REPORT
    assert eod.run(CONFIG,path,clock=clock,download=download)=="CACHE_PUBLISHED"
    assert eod.run(CONFIG,path,clock=clock,download=forbidden)=="CACHE_REUSED"
    assert calls==[1]


def test_lock_released_on_failure(tmp_path):
    path=tmp_path/"cache.json"
    clock=lambda:datetime(2026,12,9,8,30,tzinfo=ZoneInfo("Asia/Kolkata"))
    def failed(*args):
        raise TimeoutError("simulated")
    with pytest.raises(TimeoutError):
        eod.run(CONFIG,path,clock=clock,download=failed)
    assert eod.run(CONFIG,path,clock=clock,download=lambda *_:REPORT)=="CACHE_PUBLISHED"
