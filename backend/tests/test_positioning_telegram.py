"""Offline delivery/outbox acceptance; send_message is never called live."""
from copy import deepcopy
from pathlib import Path
import importlib.util
import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from app.scanner.short_covering_long_unwinding import positioning_telegram as t, routes
from app.scanner.short_covering_long_unwinding.notification_stream import MAX_STREAM, STRATEGY
from app.scanner.short_covering_long_unwinding.live_worker import PositioningScanner, RESULT_MAX_BYTES
from app.scanner.vptx_live_mailbox import SOURCE, write_snapshot
from tests.test_positioning_live import BASE
from tests.test_positioning_quality import live_prefix,live_follow


def event(n=1,*,state="TRIGGERED",ident=None,generation="instance:1",symbol="NIFTY"):
    return {"ordinal":n,"event_id":ident or format(n,"064x"),"setup_id":"a"*64,
            "underlying":symbol,"contract":f"{symbol}:future","expiry":"2026-12-29",
            "session_date":"2026-12-07","generation":generation,"state":state,"direction":"BULLISH",
            "positioning":None if state=="PRE_IMPULSE" else "SHORT_COVERING",
            "source_ns":BASE+n,"arm_source_ns":BASE+1,"price":100. if state=="PRE_IMPULSE" else 101.2,
            "score":65.,"trigger_level":101.,"entry_limit":102.,"invalidation_level":98.,
            "reason":"PRESSURE_BEFORE_STRUCTURE" if state=="PRE_IMPULSE" else "STRUCTURE_CONFIRMED",
            **({"oi_confirmation":{"classification":"SHORT_COVERING","delta":-10,"price_delta":1.2,
                 "source_ns":BASE+n,"interval_start_ns":BASE}} if state=="TRIGGERED" else {})}


def frame(events=(),*,stream="a",latest=None,generation="instance:1"):
    return {"version":1,"source":SOURCE,"strategy":STRATEGY,"generation":generation,
            "scanner_only":True,"order_routing_enabled":False,"owns_broker_websocket":False,
            "input_status":"TRACKING","notification_stream":{"id":stream*32,
            "last_ordinal":len(events) if latest is None else latest,"events":list(events)}}


def test_real_worker_event_schema_and_first_attach_no_replay(tmp_path):
    c=PositioningScanner();f=live_prefix()
    initial=c.step(f)
    box=t.PositioningOutbox(tmp_path/"outbox.sqlite3")
    box.ingest(initial,configured=True)
    out=c.step(live_follow(f))
    for e in out["notification_stream"]["events"]:
        assert t.valid_event(e,e["ordinal"],out["generation"])
    box.ingest(out,configured=True)
    box.ingest(out,configured=True)
    first=box.claim(1)
    assert first and "TRIGGERED" in first[1] and "SHORT COVERING" in first[1]
    box.finish(first,("SENT",0),1)
    assert box.claim(2) is None
    assert box.status(True,True,0)["sent"]==1
    assert box.status(True,True,0)["unconfirmed_suppressed"]>=1
    box.close()
    other=t.PositioningOutbox(tmp_path/"first_attach.sqlite3")
    other.ingest(out,configured=True)
    assert other.claim(3) is None and other.status(True,True,0)["baseline_skipped"]==len(out["notification_stream"]["events"])
    other.close()


def test_two_indices_dedup_restart_and_ambiguous_delivery(tmp_path):
    path=tmp_path/"outbox.sqlite3"
    box=t.PositioningOutbox(path)
    box.ingest(frame(),configured=True)
    f=frame([event(1),event(2,symbol="BANKNIFTY")])
    box.ingest(f,configured=True)
    a=box.claim(1);assert "NIFTY" in a[1]
    box.finish(a,("RATE_LIMIT",5),1)
    assert box.claim(5) is None
    a2=box.claim(6);assert a2[0]==a[0]
    box.finish(a2,("SENT",0),6)
    b=box.claim(7);assert "BANKNIFTY" in b[1]
    box.close() # crash in flight (no retry)
    box=t.PositioningOutbox(path)
    box.ingest(f,configured=True)
    old=event(1,ident=b[0],generation="instance:2",symbol="BANKNIFTY")
    box.ingest(frame([old],stream="b",generation="instance:2"),configured=True)
    assert box.claim(8) is None
    stats=box.status(True,True,0)
    assert stats["unknown"]==stats["sent"]==stats["stream_restarts"]==1
    box.close()


def test_foreign_malformed_generation_and_no_age_cutoff(tmp_path):
    box=t.PositioningOutbox(tmp_path/"out.sqlite3")
    box.ingest(frame(),configured=True)
    good=frame([event(1)])
    for path,value in (("strategy","VPTX"),("version",True),("owns_broker_websocket",True),
                       ("input_status","SOURCE_DISABLED"),("order_routing_enabled",True)):
        bad=deepcopy(good);bad[path]=value;box.ingest(bad,configured=True)
    invalid=deepcopy(good);invalid["notification_stream"]["events"][0]["state"]=[]
    box.ingest(invalid,configured=True)
    invalid=deepcopy(good);invalid["notification_stream"]["events"][0]["price"]=float("nan")
    box.ingest(invalid,configured=True)
    invalid=deepcopy(good);invalid["generation"]="wrong";box.ingest(invalid,configured=True)
    assert box.status(True,True,0)["last_ordinal"]==0
    box.ingest(good,configured=True)
    # Arbitrarily far delivery time: source timestamp remains an identity.
    item=box.claim(10**12);assert item
    box.finish(item,("SENT",0),10**12)
    box.close()


def test_bounded_overflow_gap_and_disabled_cursor(tmp_path,monkeypatch):
    monkeypatch.setattr(t,"MAX_PENDING",1)
    box=t.PositioningOutbox(tmp_path/"out.sqlite3")
    box.ingest(frame(),configured=True)
    box.ingest(frame([event(4),event(5)],latest=5),configured=True)
    s=box.status(True,True,0)
    assert s["missed"]==3 and s["overflow"]==1 and s["pending"]==1
    box.cancel_pending()
    box.ingest(frame([event(6)],latest=6),configured=False)
    assert box.status(False,False,0)["disabled"]==2
    assert box.claim(100) is None
    box.close()


def test_network_thread_isolation_with_offline_blocking_stub(tmp_path):
    box=t.PositioningOutbox(tmp_path/"out.sqlite3");box.ingest(frame(),configured=True)
    box.ingest(frame([event(1)]),configured=True);item=box.claim(1)
    started=Event();release=Event()
    def stub():
        started.set()
        assert release.wait(2)
        return ("SENT",0)
    with ThreadPoolExecutor(max_workers=1) as pool:
        task=pool.submit(stub);assert started.wait(1)
        box.ingest(frame([event(1),event(2)]),configured=True)
        assert box.status(True,True,0)["pending"]==2
        release.set();box.finish(item,task.result(timeout=2),2)
    assert box.claim(2)[0]==event(2)["event_id"]
    box.close()


def test_config_extraction_only_allowlisted_values_and_opt_out(tmp_path):
    path=Path(__file__).resolve().parents[2]/"deploy/configure-positioning-telegram.py"
    spec=importlib.util.spec_from_file_location("positioning_config",path)
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    source=tmp_path/"env";dest=tmp_path/"private"/"config.json"
    source.write_text("TELEGRAM_BOT_TOKEN=fake:token\nTELEGRAM_CHAT_ID=123\nANGEL_PASSWORD=do-not-copy\n")
    mod.install(source,dest)
    assert json.loads(dest.read_text())=={"enabled":True,"token":"fake:token","chat_id":"123"}
    assert dest.stat().st_mode&0o777==0o600
    source.write_text(source.read_text()+"POSITIONING_TELEGRAM_ENABLED=false\n")
    mod.install(source,dest)
    assert json.loads(dest.read_text())=={"enabled":False,"token":"","chat_id":""}


def test_route_strips_ring_and_allows_only_public_counters(tmp_path,monkeypatch):
    c=PositioningScanner();f=live_prefix();c.step(f);data=c.step(live_follow(f))
    data["published_at_ms"]=BASE//1_000_000
    result=tmp_path/"result.json";status=tmp_path/"status.json"
    write_snapshot(result,data,max_bytes=RESULT_MAX_BYTES)
    write_snapshot(status,{"status":"READY","configured":True,"published_at_ms":BASE//1_000_000,
                          "sent":3,"pending":2,"token":"private-token","chat_id":"private-chat"})
    monkeypatch.setattr(routes,"RESULT_PATH",result)
    monkeypatch.setattr(routes,"TELEGRAM_STATUS_PATH",status)
    monkeypatch.setattr(routes,"live_generation",lambda:f["generation"])
    out=routes.live()
    assert "notification_stream" not in out
    assert out["telegram"]["status"]=="READY" and out["telegram"]["sent"]==3
    assert "private-token" not in json.dumps(out)
    status.unlink()
    assert routes.live()["telegram"]["status"]=="UNAVAILABLE"
    assert routes.live()["scanner_active"]


def test_full_ring_and_ui_alert_bound_fit_mailbox(tmp_path):
    c=PositioningScanner();f=live_prefix();c.step(f);data=c.step(live_follow(f))
    events=[]
    for i in range(1,MAX_STREAM+1):
        q=event(i);q["contract"]="c"*160;q["generation"]="g"*128
        events.append(q)
    data["notification_stream"]={"id":"a"*32,"last_ordinal":MAX_STREAM,"events":events}
    for symbol in data["symbols"]:
        symbol["recent_alerts"]=[{"ordinal":i,"state":"PRE_IMPULSE","direction":"BULLISH",
            "positioning":None,"source_ns":BASE+i,"price":26000.123456789,"score":100.,
            "trigger_level":26001.123456789,"entry_limit":26002.123456789,
            "invalidation_level":25990.123456789,"reason":"PRESSURE_BEFORE_STRUCTURE"} for i in range(1,25)]
    write_snapshot(tmp_path/"result.json",data,max_bytes=RESULT_MAX_BYTES)


def test_only_confirmed_entries_reach_outbox(tmp_path):
    box=t.PositioningOutbox(tmp_path/"confirmed.sqlite3")
    box.ingest(frame(),configured=True)
    arm=event(1,state="PRE_IMPULSE")
    pending={**event(2),"positioning":None}
    terminal={**event(3,state="INVALIDATED"),"positioning":None}
    confirmed=event(4)
    box.ingest(frame([arm,pending,terminal,confirmed]),configured=True)
    item=box.claim(1)
    assert item and "Alert type: SHORT COVERING" in item[1]
    box.finish(item,("SENT",0),1)
    assert box.claim(2) is None
    assert box.status(True,True,0)["unconfirmed_suppressed"]==3
    box.close()


def test_upgrade_cancels_legacy_pending_queue_once(tmp_path):
    path=tmp_path/"legacy.sqlite3"
    old=t.Outbox(path)
    with old.db:
        old.db.execute("INSERT INTO alerts(id,message,status) VALUES(?,?,?)",("legacy","unconfirmed warning","PENDING"))
    old.close()
    box=t.PositioningOutbox(path)
    assert box.claim(1) is None
    assert box.status(True,True,0)["legacy_pending_cancelled"]==1
    box.ingest(frame(),configured=True)
    box.ingest(frame([event(1)]),configured=True)
    box.close()
    box=t.PositioningOutbox(path)
    assert box.claim(2) is not None
    box.close()


def test_explicit_alert_type_preserves_oi_uncertainty_and_four_regimes():
    for direction,watch,alternative,labels in (("BULLISH","SHORT COVERING","LONG BUILD UP",("SHORT_COVERING","LONG_BUILD_UP")),("BEARISH","LONG UNWINDING","SHORT BUILD UP",("LONG_UNWINDING","SHORT_BUILD_UP"))):
        e={**event(state="PRE_IMPULSE"),"direction":direction}
        text=t.message(e)
        assert "SHORT COVERING & LONG UNWINDING |" in text
        assert f"Alert type: {watch} WATCH (UNCONFIRMED)" in text
        assert "OI pending" in text and alternative+" also possible" in text
        for label in labels:
            text=t.message({**e,"positioning":label,"state":"TRIGGERED"})
            assert "Alert type: "+label.replace("_"," ") in text
            assert "UNCONFIRMED" not in text


def test_sender_rejects_label_without_valid_oi_proof_but_preserves_following_entry(tmp_path):
    box=t.PositioningOutbox(tmp_path/"proof.sqlite3")
    box.ingest(frame(),configured=True)
    missing=event(1);missing.pop("oi_confirmation")
    wrong=event(2);wrong["oi_confirmation"]["delta"]=10
    future=event(3);future["oi_confirmation"]["source_ns"]=BASE+10
    good=event(4)
    box.ingest(frame([missing,wrong,future,good]),configured=True)
    assert box.status(True,True,0)["oi_evidence_rejected"]==3
    item=box.claim(1)
    assert item and item[0]==good["event_id"]
    assert "OI Δ: -10" in item[1] and "Futures price Δ: +1.20" in item[1]
    box.finish(item,("SENT",0),1)
    assert box.claim(2) is None
    box.close()
