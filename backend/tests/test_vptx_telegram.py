"""Offline, deterministic sender/outbox tests: no real Telegram calls."""
from copy import deepcopy
import importlib.util
import json
from pathlib import Path
from urllib.error import HTTPError

import pytest

from app.scanner.vptx_live_worker import LiveScanner
from app.scanner.vptx_telegram import Outbox, send_message
from app.scanner.vptx_live_mailbox import SOURCE
from tests.test_vptx_early_entry import IMPULSE, replay_frame
from tests.test_vptx_live_worker import NOW


def event(n, *, group="a", pattern="V_REVERSAL", status="TRIGGERED"):
    return {"ordinal": n, "group_id": group*64, "underlying": "NIFTY",
            "direction": "BUY", "pattern": pattern, "status": status,
            "source_at_ms": NOW+n, "observed_at_ms": NOW+100000+n,
            "reference_price": 25000.6, "micro_pivot": 25000.4,
            "entry_limit": 25002, "invalidation_price": 24999}


def frame(events=(), *, stream="a", latest=None):
    return {"version":1,"source":SOURCE,"scanner_only":True,"order_routing_enabled":False,
            "notification_stream":{"id":stream*32,
                                   "last_ordinal":latest if latest is not None else len(events),
                                   "events":list(events)}}


def test_actual_live_prefix_creates_both_alert_stages_but_bootstrap_does_not():
    scanner=LiveScanner()
    f,now=replay_frame(IMPULSE[:24])
    initial=scanner.step(f,now)
    assert initial["notification_stream"]["events"]==[]
    f,now=replay_frame(IMPULSE)
    armed=scanner.step(f,now)
    events=armed["notification_stream"]["events"]
    assert any(e["status"]=="ARMED" for e in events)
    f,now=replay_frame(IMPULSE+[IMPULSE[-1]+i for i in (.4,.8,1.2)])
    # Delayed exchange observation is valid; the mailbox itself must be alive.
    f["published_at_ms"] = now+180000
    triggered=scanner.step(f,now+180000)
    ring=triggered["notification_stream"]
    assert any(e["status"]=="TRIGGERED" for e in ring["events"])
    assert scanner.step(f,now+360000)["notification_stream"]==ring
    other=LiveScanner()
    assert other.step(f,now)["notification_stream"]["events"]==[]


def test_grouping_baseline_dedup_persistence_and_retry(tmp_path):
    path=tmp_path/"delivery.sqlite3"
    out=Outbox(path, enforce_entry_identity=False)
    out.ingest(frame([event(1)]),configured=True)
    assert out.claim(1) is None # first attach never replays historical alerts
    f=frame([event(1), event(2,group="b",pattern="V_REVERSAL",status="TRIGGERED"),
             event(3,group="b",pattern="COMPRESSION_REVERSAL",status="TRIGGERED")])
    out.ingest(f,configured=True)
    out.ingest(f,configured=True)
    item=out.claim(1)
    assert "V REVERSAL" in item[1] and "COMPRESSION REVERSAL" in item[1]
    assert "EARLY ENTRY" in item[1] and "No order placed" in item[1]
    out.finish(item,("RATE_LIMIT",5),1)
    assert out.claim(5) is None
    second=out.claim(6)
    assert second[0]==item[0]
    out.finish(second,("SENT",0),6)
    assert out.status(True,True,NOW)["sent"]==1
    out.close()
    out=Outbox(path, enforce_entry_identity=False)
    out.ingest(f,configured=True)
    assert out.claim(7) is None
    # Replay same canonical group in a restarted scanner stream is idempotent.
    out.ingest(frame([event(1,group="b",status="TRIGGERED")],stream="b"),configured=True)
    assert out.claim(7) is None
    out.close()


def test_ambiguous_inflight_restart_never_resends(tmp_path):
    path=tmp_path/"delivery.sqlite3"
    out=Outbox(path, enforce_entry_identity=False)
    out.ingest(frame(),configured=True)
    out.ingest(frame([event(1)]),configured=True)
    assert out.claim(1)
    out.close() # simulated crash after submission
    out=Outbox(path, enforce_entry_identity=False)
    assert out.claim(5) is None
    assert out.status(True,True,NOW)["unknown"]==1
    out.close()


def test_gap_overflow_disabled_and_foreign_frame(tmp_path,monkeypatch):
    from app.scanner import vptx_telegram as t
    monkeypatch.setattr(t,"MAX_PENDING",1)
    out=Outbox(tmp_path/"queue.sqlite3", enforce_entry_identity=False)
    out.ingest(frame(),configured=True)
    f=frame([event(4,group="a"),event(5,group="b")],latest=5)
    out.ingest(f,configured=True)
    status=out.status(True,True,NOW)
    assert status["missed"]==3 and status["overflow"]==1 and status["pending"]==1
    out.cancel_pending()
    assert out.status(False,False,NOW)["disabled"]==1
    out.ingest(frame([event(6,group="c")],latest=6),configured=False)
    assert out.status(False,False,NOW)["disabled"]==2
    f=frame([event(7,group="d")],latest=7)
    f["scanner_only"]=False
    out.ingest(f,configured=True)
    assert out.claim(10) is None
    out.close()


class Response:
    def __init__(self, value): self.value=value
    def __enter__(self): return self
    def __exit__(self,*a): pass
    def read(self,*a): return json.dumps(self.value).encode()


def test_sender_ack_rate_limit_and_ambiguous_outcome(monkeypatch):
    from app.scanner import vptx_telegram as t
    monkeypatch.setattr(t.request,"urlopen",lambda *a,**kw:Response({"ok":True}))
    assert send_message("fake:token","123","test")==("SENT",0)
    monkeypatch.setattr(t.request,"urlopen",lambda *a,**kw:Response({"ok":False}))
    assert send_message("fake:token","123","test")==("UNKNOWN",0)
    def timeout(*a,**kw): raise TimeoutError("secret must not escape")
    monkeypatch.setattr(t.request,"urlopen",timeout)
    assert send_message("fake:token","123","test")==("UNKNOWN",0)
    def limit(*a,**kw):
        from io import BytesIO
        raise HTTPError("https://api.telegram.org/botfake:token/sendMessage",429,"limited",{},BytesIO(b'{"parameters":{"retry_after":7}}'))
    monkeypatch.setattr(t.request,"urlopen",limit)
    assert send_message("fake:token","123","test")==("RATE_LIMIT",7)


def test_config_installer_only_copies_telegram(tmp_path):
    path=Path(__file__).resolve().parents[2]/"deploy/configure-vptx-telegram.py"
    spec=importlib.util.spec_from_file_location("vptx_config",path)
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    source=tmp_path/"source.env";target=tmp_path/"secrets"/"telegram.json"
    source.write_text("TELEGRAM_BOT_TOKEN=fake:token\nTELEGRAM_ADMIN_CHAT_IDS=123,456\nANGEL_PASSWORD=do-not-copy\n")
    mod.install(source,target)
    assert json.loads(target.read_text())=={"enabled":True,"token":"fake:token","chat_id":"123"}
    assert target.stat().st_mode & 0o777==0o600
    source.write_text(source.read_text()+"VPTX_TELEGRAM_ENABLED=false\n")
    mod.install(source,target)
    assert json.loads(target.read_text())=={"enabled":False,"token":"","chat_id":""}


def test_destination_change_cancels_old_pending_without_exposing_secrets(tmp_path):
    out=Outbox(tmp_path/"delivery.sqlite3", enforce_entry_identity=False)
    out.bind_configuration(True,"fake:old","123")
    out.ingest(frame(),configured=True)
    out.ingest(frame([event(1)]),configured=True)
    assert out.status(True,True,NOW)["pending"]==1
    out.bind_configuration(True,"fake:new","456")
    assert out.claim(1) is None
    assert out.status(True,True,NOW)["disabled"]==1
    assert "fake:" not in json.dumps(out.status(True,True,NOW))
    out.close()


def test_live_api_hides_notification_ring_and_only_allows_safe_status(tmp_path,monkeypatch):
    from app.scanner import vpt_x_reversal_routes as routes, vptx_live_mailbox as mailbox, vptx_telegram as t
    s=LiveScanner()
    f,now=replay_frame(IMPULSE)
    result=s.step(f,now)
    monkeypatch.setattr(mailbox,"RESULT_PATH",tmp_path/"result.json")
    monkeypatch.setattr(t,"STATUS_PATH",tmp_path/"status.json")
    monkeypatch.setattr(routes,"_live_generation_provider",lambda:f["generation"])
    monkeypatch.setattr(routes,"_now_ms",lambda:now)
    mailbox.write_snapshot(mailbox.RESULT_PATH,result)
    mailbox.write_snapshot(t.STATUS_PATH,{"status":"READY","configured":True,"published_at_ms":now,
                                           "stream_attached":True,"sent":3,"pending":2,"alert_policy":"EARLY_ENTRY_ONLY","suppressed_prearm":5,"cancelled_prearm":1,"token":"not-public","chat_id":"not-public"})
    live=routes.live()
    assert "notification_stream" not in live
    assert live["telegram"]=={"status":"READY","configured":True,"stream_attached":True,"sent":3,"pending":2,
                              "alert_policy":"EARLY_ENTRY_ONLY","suppressed_prearm":5,"cancelled_prearm":1}
    assert "not-public" not in json.dumps(live)
    monkeypatch.setattr(routes,"_now_ms",lambda:now+180000)
    assert routes.live()["telegram"]["status"]=="UNAVAILABLE"
    assert routes.live()["scanner_active"]


def test_slow_network_does_not_block_ingestion_or_duplicate_claim(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from time import perf_counter

    out=Outbox(tmp_path/"delivery.sqlite3", enforce_entry_identity=False)
    out.ingest(frame(),configured=True)
    out.ingest(frame([event(1)]),configured=True)
    item=out.claim(1)
    gate=Event()
    def mock_network():
        gate.wait(3)
        return "SENT",0
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(mock_network)
        try:
            start=perf_counter()
            out.ingest(frame([event(1),event(2,group="b")]),configured=True)
            assert perf_counter()-start<1
            assert out.status(True,True,NOW)["pending"]==2
            assert not future.done()
        finally:
            gate.set()
        out.finish(item,future.result(),2)
    next_item=out.claim(3)
    assert next_item[0]!=item[0]
    out.close()


def test_prearm_is_consumed_but_never_queued_even_with_mixed_group(tmp_path):
    out=Outbox(tmp_path/"entry-only.sqlite3", enforce_entry_identity=False)
    out.ingest(frame(),configured=True)
    a=event(1,status="ARMED")
    b=event(2,status="ARMED",pattern="COMPRESSION_REVERSAL")
    c=event(3,status="TRIGGERED",pattern="SWING_EXHAUSTION")
    f=frame([a,b,c])
    out.ingest(f,configured=True)
    out.ingest(f,configured=True)
    status=out.status(True,True,NOW)
    assert status["suppressed_prearm"]==2
    assert status["last_ordinal"]==3 and status["missed"]==0
    assert status["alert_policy"]=="EARLY_ENTRY_ONLY"
    item=out.claim(1)
    assert "EARLY ENTRY" in item[1] and "SWING EXHAUSTION" in item[1]
    assert "COMPRESSION REVERSAL" not in item[1] and "PRE-ARM" not in item[1]
    out.finish(item,("SENT",0),1)
    assert out.claim(2) is None
    out.ingest(frame([event(1,status="ARMED")],stream="b"),configured=True)
    assert out.claim(2) is None
    assert out.status(True,True,NOW)["suppressed_prearm"]==3
    out.close()


def test_upgrade_cancels_queued_legacy_warning_without_losing_entry(tmp_path):
    path=tmp_path/"legacy.sqlite3"
    out=Outbox(path, enforce_entry_identity=False)
    with out.db:
        out.db.execute("INSERT INTO alerts(id,message,status) VALUES(?,?,?)",
                       ("old-arm","VPT-X REVERSAL | NIFTY | BUY | PRE-ARM WARNING\nlegacy","PENDING"))
        out.db.execute("INSERT INTO alerts(id,message,status) VALUES(?,?,?)",
                       ("old-entry","VPT-X REVERSAL | NIFTY | BUY | EARLY ENTRY\nentry","PENDING"))
        out.db.execute("INSERT INTO alerts(id,message,status) VALUES(?,?,?)",
                       ("old-flight","VPT-X REVERSAL | BANKNIFTY | SELL | PRE-ARM WARNING\nlegacy","IN_FLIGHT"))
    out.close()
    out=Outbox(path, enforce_entry_identity=False)
    status=out.status(True,True,NOW)
    assert status["cancelled_prearm"]==1 and status["unknown"]==1
    assert status["pending"]==1
    assert out.claim(1)[0]=="old-entry"
    out.close()


def test_alert_message_explicit_reversal_pattern_direction_and_stage():
    from app.scanner.vptx_telegram import alert_message
    for direction,reversal in (("BUY","BULLISH REVERSAL"),("SELL","BEARISH REVERSAL")):
        for pattern in ("SWING_EXHAUSTION","COMPRESSION_REVERSAL","V_REVERSAL"):
            msg=alert_message([{**event(1,pattern=pattern,status="TRIGGERED"),"direction":direction}])
            assert "Reversal direction: "+reversal in msg
            assert "Reversal type (early entry): "+pattern.replace("_"," ") in msg
            with pytest.raises(ValueError,match="early-entry only"):
                alert_message([event(1,status="ARMED")])


def health_time(day=10,hour=9,minute=0,year=2026):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    return datetime(year,12,day,hour,minute,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()


def healthy_frame(now):
    return {**frame(), "published_at_ms":int(now*1000),
            "source_published_at_ms":int(now*1000), "source_heartbeat_ok":True,
            "owns_broker_websocket":False, "runtime_health":{"input_status":"OK"},
            "symbols":[{"underlying":s,"status":"NO_LIVE_TICKS"} for s in ("NIFTY","BANKNIFTY")]}


def test_health_once_per_verified_session_survives_restart(tmp_path):
    now=health_time()
    path=tmp_path/"health.sqlite3"
    out=Outbox(path, enforce_entry_identity=False)
    out.enqueue_health(healthy_frame(now),configured=True,now=now)
    out.enqueue_health(healthy_frame(now),configured=True,now=now)
    item=out.claim(now,frame=healthy_frame(now))
    assert item[0]=="health:2026-12-10"
    assert "<b>I AM WORKING</b>" in item[1]
    assert "live ticks not verified" in item[1]
    out.finish(item,("SENT",0),now)
    out.close()
    out=Outbox(path, enforce_entry_identity=False)
    out.enqueue_health(healthy_frame(now),configured=True,now=now)
    assert out.claim(now,frame=healthy_frame(now)) is None
    tomorrow=health_time(11)
    out.enqueue_health(healthy_frame(tomorrow),configured=True,now=tomorrow)
    assert out.claim(tomorrow,frame=healthy_frame(tomorrow))[0]=="health:2026-12-11"
    out.close()


@pytest.mark.parametrize("now",[health_time(hour=8,minute=59),health_time(minute=15),
                                health_time(12),health_time(25),health_time(year=2028)])
def test_health_window_holidays_weekends_unknown_calendar(tmp_path,now):
    out=Outbox(tmp_path/"health.sqlite3", enforce_entry_identity=False)
    out.enqueue_health(healthy_frame(now),configured=True,now=now)
    assert out.claim(now,frame=healthy_frame(now)) is None
    assert out.status(True,True,NOW)["health_session"]==""
    out.close()


def test_health_fail_closed_and_revalidate_before_network(tmp_path):
    now=health_time()
    out=Outbox(tmp_path/"health.sqlite3", enforce_entry_identity=False)
    good=healthy_frame(now)
    for bad in (None,{**good,"source_heartbeat_ok":False},
                {**good,"published_at_ms":int(now*1000)-5000},
                {**good,"source_published_at_ms":int(now*1000)-5000},
                {**good,"runtime_health":{"input_status":"PARTIAL_FRAME"}},
                {**good,"symbols":[{"underlying":"NIFTY","status":"DEGRADED"}]},
                {**good,"order_routing_enabled":True}):
        out.enqueue_health(bad,configured=True,now=now)
        assert out.claim(now,frame=bad) is None
    out.enqueue_health(good,configured=False,now=now)
    assert out.claim(now,frame=good) is None
    out.enqueue_health(good,configured=True,now=now)
    assert out.claim(now,frame=None) is None
    out.ingest(frame(),configured=True)
    out.ingest(frame([event(1)]),configured=True)
    entry=out.claim(now,frame=None)
    assert entry[0]=="a"*64
    out.finish(entry,("SENT",0),now)
    closed=health_time(minute=15)
    out.enqueue_health(healthy_frame(closed),configured=True,now=closed)
    assert out.claim(closed,frame=healthy_frame(closed)) is None
    assert out.status(True,True,NOW)["health_cancelled"]==1
    out.close()


def test_health_rate_limit_retry_cannot_escape_window(tmp_path):
    now=health_time(minute=14)+58
    out=Outbox(tmp_path/"health.sqlite3", enforce_entry_identity=False)
    out.enqueue_health(healthy_frame(now),configured=True,now=now)
    item=out.claim(now,frame=healthy_frame(now))
    out.finish(item,("RATE_LIMIT",10),now)
    later=now+11
    assert out.claim(later,frame=healthy_frame(later)) is None
    out.enqueue_health(healthy_frame(later),configured=True,now=later)
    assert out.status(True,True,NOW)["pending"]==0
    out.close()


def test_telegram_html_bold_and_direction_colour(monkeypatch):
    from app.scanner import vptx_telegram as t
    captured=[]
    def mock(req,**kwargs):
        captured.append(json.loads(req.data))
        return Response({"ok":True})
    monkeypatch.setattr(t.request,"urlopen",mock)
    for direction,colour in (("BUY","🟢"),("SELL","🔴")):
        message=t.alert_message([{**event(1,pattern="COMPRESSION_REVERSAL"),"direction":direction}])
        assert message.startswith(colour+" <b>VPT-X REVERSAL SCANNER")
        assert "<b>COMPRESSION REVERSAL</b>" in message
        assert "<b>EARLY ENTRY</b>" in message
        assert t.send_message("fake:token","123",message,parse_mode="HTML")==("SENT",0)
    assert all(p["parse_mode"]=="HTML" for p in captured)
    assert t.send_message("fake:token","123","SHORT COVERING & LONG UNWINDING")==("SENT",0)
    assert "parse_mode" not in captured[-1]
    assert captured[-1]["text"]=="SHORT COVERING & LONG UNWINDING"


def test_invalid_health_calendar_timestamp_never_blocks_normal_entry(tmp_path):
    from app.scanner.vptx_telegram import premarket_session
    assert premarket_session(10**12) is None
    out=Outbox(tmp_path/"clock.sqlite3", enforce_entry_identity=False)
    out.ingest(frame(),configured=True)
    out.ingest(frame([event(1)]),configured=True)
    assert out.claim(10**12,frame=frame())[0]=="a"*64
    out.close()


def test_duplicate_delayed_and_missed_early_entry_alerts_preserve_policy(tmp_path):
    out = Outbox(tmp_path / "policy.sqlite3", enforce_entry_identity=False)
    try:
        # First attach establishes baseline at ordinal 0.
        out.ingest(frame(), configured=True)
        assert out.claim(1) is None

        # Pre-arm ARMED warning (ordinal 1) is suppressed under EARLY_ENTRY_ONLY.
        armed = event(1, group="a", status="ARMED")
        out.ingest(frame([armed], latest=1), configured=True)
        assert out.claim(1) is None

        # Gap (ordinal 2 missed) and delayed delivery on ordinal 3 (observed_at_ms > source_at_ms).
        delayed = event(3, group="b", status="TRIGGERED")
        delayed["observed_at_ms"] = delayed["source_at_ms"] + 45_000
        out.ingest(frame([delayed], latest=3), configured=True)
        # Exact duplicate ingestion must not enqueue a second message.
        out.ingest(frame([delayed], latest=3), configured=True)

        claimed = out.claim(2)
        assert claimed is not None
        assert "EARLY ENTRY" in claimed[1]
        assert "PRE-ARM WARNING" not in claimed[1]
        assert "Source:" in claimed[1] and "Observed:" in claimed[1]
        out.finish(claimed, ("SENT", 0), 2)
        assert out.claim(3) is None

        status = out.status(True, True, NOW)
        assert status["alert_policy"] == "EARLY_ENTRY_ONLY"
        assert status["sent"] == 1
        assert status["missed"] == 1
        assert status["suppressed_prearm"] == 1
    finally:
        out.close()



def test_live_heartbeats_published_while_api_reads_are_not_future(tmp_path, monkeypatch):
    from app.scanner import vpt_x_reversal_routes as routes, vptx_live_mailbox as mailbox, vptx_telegram as t
    scanner = LiveScanner()
    frame, now = replay_frame(IMPULSE)
    result = scanner.step(frame, now)
    clock = [now]
    result["published_at_ms"] = now + 1
    result["source_published_at_ms"] = now + 1
    monkeypatch.setattr(mailbox, "RESULT_PATH", tmp_path / "result.json")
    monkeypatch.setattr(t, "STATUS_PATH", tmp_path / "status.json")
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: frame["generation"])
    monkeypatch.setattr(routes, "_now_ms", lambda: clock[0])
    mailbox.write_snapshot(mailbox.RESULT_PATH, result)
    mailbox.write_snapshot(t.STATUS_PATH, {"status": "READY", "configured": True, "published_at_ms": now + 2})
    read = mailbox.read_snapshot

    def read_advancing(path, **kwargs):
        clock[0] += 1
        return read(path, **kwargs)

    monkeypatch.setattr(mailbox, "read_snapshot", read_advancing)
    live = routes.live()
    assert live["worker_heartbeat_ok"] and live["source_heartbeat_ok"]
    assert live["telegram"]["status"] == "READY"
    assert live["telegram"]["configured"] is True
    # Strict rejection of truly future and stale timestamps stays in force.
    for stamp in (now + 1000, now - 5000):
        mailbox.write_snapshot(t.STATUS_PATH, {"status": "READY", "configured": True, "published_at_ms": stamp})
        unavailable = routes.live()["telegram"]
        assert unavailable["status"] == "UNAVAILABLE"
        assert unavailable["configuration_known"] is False
    t.STATUS_PATH.unlink()
    assert routes.live()["telegram"]["reason"] == "STATUS_UNREADABLE"
