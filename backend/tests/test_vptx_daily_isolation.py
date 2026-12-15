"""End-to-end optional context isolation on identical accepted mailbox input."""
from datetime import datetime
import socket
from urllib.request import OpenerDirector
from zoneinfo import ZoneInfo

import pytest

from app.scanner import vptx_live_worker as worker
from app.scanner.vptx_daily_context import DailyContextReader, validate, load_cache
from app.scanner.vptx_live_mailbox import read_snapshot, write_snapshot
from app.scanner.vptx_live_worker import WorkerRuntime
from tests.test_vptx_early_entry import IMPULSE
from tests.test_vptx_runtime_reliability import ring_frame


def baseline(result):
    # Ignore only independent worker ID, runtime timing, and optional
    # advisory payload. All candidate states and alerts must remain equal.
    result.pop("processing_ms",None)
    result["runtime_health"].pop("performance",None)
    result["notification_stream"].pop("id",None)
    for item in result["symbols"]:
        item.pop("daily_context",None)
    return result


@pytest.mark.parametrize("failure",["none","missing","corrupt","unexpected"])
def test_context_never_changes_scanner_or_notifications(tmp_path,monkeypatch,failure):
    feed=tmp_path/"feed.json"
    out0,out1=tmp_path/"baseline.json",tmp_path/"context.json"
    calls=[]
    cache=tmp_path/"daily.json"
    if failure=="corrupt":
        cache.write_text("{malformed")
    def loader(path,day):
        calls.append(day)
        if failure=="unexpected":
            raise RuntimeError("injected advisory-only failure")
        if failure in {"missing","corrupt"}:
            return load_cache(path,day)
        payload={"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":day.isoformat(),
                 "previous_session":"2026-12-04","indices":{
                    "NIFTY":{"open":25000,"high":25100,"low":24900,"close":25050},
                    "BANKNIFTY":{"open":60000,"high":60200,"low":59800,"close":60100}}}
        return validate(payload,day)
    def forbidden(*args,**kwargs):
        pytest.fail("unexpected network access from scanner cycle")
    monkeypatch.setattr(socket,"create_connection",forbidden)
    monkeypatch.setattr(OpenerDirector,"open",forbidden)
    monkeypatch.setattr(worker,"notify_systemd",lambda _:None)
    a=WorkerRuntime(feed,out0)
    b=WorkerRuntime(feed,out1,daily_context=DailyContextReader(cache,loader=loader))
    for prices in (IMPULSE[:24],IMPULSE,IMPULSE+[IMPULSE[-1]+x for x in (.4,.8,1.2)],
                   IMPULSE+[IMPULSE[-1]+x for x in (.4,.8,1.2,4,6,8)]):
        frame,stamp=ring_frame(prices)
        write_snapshot(feed,frame)
        original=feed.read_bytes()
        assert a.cycle(stamp) and b.cycle(stamp)
        assert feed.read_bytes()==original
        x,y=read_snapshot(out0),read_snapshot(out1)
        assert all("daily_context" in item for item in y["symbols"])
        if failure!="none":
            assert all(item["daily_context"]["quality"]=="UNAVAILABLE" for item in y["symbols"])
        else:
            assert all(item["daily_context"]["quality"]=="PREVIOUS_SESSION_SPOT_CONTEXT" for item in y["symbols"])
        assert baseline(x)==baseline(y)
    assert len(calls)==1
    assert any(e["status"]=="TRIGGERED" for e in read_snapshot(out1)["notification_stream"]["events"])


def test_gap_and_partial_spot_only_remove_advisory_context(tmp_path,monkeypatch):
    monkeypatch.setattr(worker,"notify_systemd",lambda _:None)
    feed=tmp_path/"feed.json"
    result=tmp_path/"result.json"
    class Reader:
        def view(self,now_ms,symbol,spot):
            if spot is None:
                return {"quality":"SPOT_UNAVAILABLE"}
            return {"quality":"PREVIOUS_SESSION_SPOT_CONTEXT","previous_session":"2026-12-04",
                    "previous_high":25100,"previous_low":24900,"previous_close":25000,
                    "previous_range":200}
    runtime=WorkerRuntime(feed,result,daily_context=Reader())
    f,now=ring_frame(IMPULSE)
    write_snapshot(feed,f)
    assert runtime.cycle(now)
    f,now=ring_frame(IMPULSE+[IMPULSE[-1]+x for x in (.4,.8,1.2)])
    f["arrivals"]["NIFTY"]["index"]=[]
    write_snapshot(feed,f)
    assert runtime.cycle(now)
    out=read_snapshot(result)
    item=next(x for x in out["symbols"] if x["underlying"]=="NIFTY")
    assert item["daily_context"]["rejection"]["quality"]=="UNAVAILABLE"
    assert any(e["status"]=="TRIGGERED" for e in out["notification_stream"]["events"])
