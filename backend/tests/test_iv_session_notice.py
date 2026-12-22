"""Volatility Pulse Pro readiness, restart-safe notices and transport failure tests."""
from dataclasses import replace
from datetime import datetime, timedelta
from threading import Event, Thread
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import json

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.config import settings
from app.core.database import Base
from app.models.iv_session_notice import IVSessionNotice
from app.scanner.iv_skew_flip.alerts.notifications import AmbiguousDeliveryError, TelegramRateLimitError
from app.scanner.iv_skew_flip.alerts.session_notice import (
    SCANNER_NAME, SessionNoticeWorker, readiness_proof, session_window,
)
from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
from app.scanner.iv_skew_flip.engine import OptionQuote
from app.scanner.iv_skew_flip.sampler import SpotSnapshot

IST = ZoneInfo("Asia/Kolkata")
NOW = datetime(2026,12,9,10,15,tzinfo=IST)
NS = int(NOW.timestamp())*1_000_000_000
WINDOW = session_window(NOW)


def inputs(stream="NIFTY_WEEKLY"):
    nifty = stream=="NIFTY_WEEKLY"
    symbol, typ, expiry = ("NIFTY","WEEKLY","2026-12-15") if nifty else ("BANKNIFTY","MONTHLY","2026-12-29")
    atm, step, radius = (25000,50,6) if nifty else (58000,100,5)
    contracts, quotes, native = [], [], []
    # One-hour-old same-session quote is valid: absolutely no max-age gate.
    stamp = WINDOW[1]
    for strike in (atm+i*step for i in range(-radius,radius+1)):
        for side in ("CE","PE"):
            token=f"{symbol}-{strike}-{side}"
            contracts.append(SimpleNamespace(token=token,strike=strike,option_type=side))
            quotes.append(OptionQuote(symbol,expiry,strike,side,stamp,100,token=token))
            native.append(SimpleNamespace(token=token,underlying=symbol,expiry=expiry,strike=strike,
                option_type=side,iv=18.0,iv_input="BROKER_NATIVE",iv_source="ANGEL_ONE",
                source_timestamp_ns=stamp,iv_timestamp_ns=stamp))
    universe=SimpleNamespace(underlying=symbol,expiry_type=typ,expiry=expiry,atm_strike=atm,strike_step=step,
                             contracts=tuple(contracts))
    snapshot={"status":"LIVE","live_samples":native}
    evaluation={"underlying":symbol,"expiry":expiry,"evaluated_at_ns":NS,"state":"WATCH",
                "completed_option_contracts":len(contracts),"completed_spot_bars":0}
    return universe,SpotSnapshot(atm,stamp),tuple(quotes),snapshot,evaluation


def proof(stream="NIFTY_WEEKLY"):
    p, reason=readiness_proof(stream,WINDOW,NS,*inputs(stream))
    assert reason=="READY"
    return p


@pytest.mark.parametrize("stream,count",[("NIFTY_WEEKLY",26),("BANKNIFTY_MONTHLY",22)])
def test_readiness_exact_roster_same_session_without_tick_age_cutoff(stream,count):
    p=proof(stream)
    assert p["quote_contracts"]==count and p["native_iv_contracts"]==count
    assert p["matched_pairs"]==3 and p["alert_state"]=="WATCH"
    assert p["oldest_quote_ns"]==WINDOW[1]


@pytest.mark.parametrize("now",[
    datetime(2026,12,9,9,14,59,tzinfo=IST),
    datetime(2026,12,9,15,30,tzinfo=IST),
    datetime(2026,12,12,10,tzinfo=IST),
    datetime(2026,12,25,10,tzinfo=IST),
])
def test_no_notice_outside_exchange_session(now):
    assert session_window(now) is None
    assert readiness_proof("NIFTY_WEEKLY",None,NS,*inputs())[0] is None


def test_no_false_ready_partial_roster_prior_day_future_and_missing_atm_iv():
    universe,spot,quotes,sampler,evaluation=inputs()
    def check(u=universe,s=spot,q=quotes,m=sampler,e=evaluation):
        return readiness_proof("NIFTY_WEEKLY",WINDOW,NS,u,s,q,m,e)
    assert check(s=replace(spot,timestamp_ns=WINDOW[1]-1))[1]=="WAITING_FOR_SESSION_SPOT"
    assert check(q=quotes[:-1])[1]=="WAITING_FOR_LOCKED_ROSTER"
    assert check(q=(*quotes[:-1],quotes[0]))[1]=="WAITING_FOR_EXACT_ROSTER"
    assert check(q=(replace(quotes[0],timestamp_ns=NS+1),*quotes[1:]))[1]=="WAITING_FOR_SESSION_QUOTES"
    assert check(e={**evaluation,"evaluated_at_ns":NS-1})[1]=="WAITING_FOR_ALERT_EVALUATION"
    assert check(m={**sampler,"live_samples":[s for s in sampler["live_samples"] if s.strike!=universe.atm_strike]})[1]=="WAITING_FOR_CURRENT_ATM_NATIVE_IV"
    assert check(m={**sampler,"live_samples":[s for s in sampler["live_samples"] if s.strike==universe.atm_strike]})[1]=="WAITING_FOR_NATIVE_IV_PAIRS"
    assert check(m={**sampler,"status":"WAITING"})[1]=="WAITING_FOR_ALERT_EVALUATION"


@pytest.fixture
def factory(tmp_path):
    engine=create_engine("sqlite:///"+str(tmp_path/"notices.sqlite"),connect_args={"check_same_thread":False})
    Base.metadata.create_all(engine,tables=[IVSessionNotice.__table__])
    yield sessionmaker(bind=engine)
    engine.dispose()


def process(worker, p, *, now_ns=NS, sender=None, configured=True, authorize=None):
    proofs=p if "NIFTY_WEEKLY" in p or "BANKNIFTY_MONTHLY" in p else {p["stream"]:p}
    return worker.process_one(now_ns=now_ns,window=WINDOW,proofs=proofs,configured=configured,
        sender=sender if sender is not None else lambda *_: None,
        authorize=authorize if authorize is not None else lambda _stream, item: item)


def test_both_indices_once_across_worker_restart_no_trade_pollution(factory):
    sent=[]
    p={stream:proof(stream) for stream in ("NIFTY_WEEKLY","BANKNIFTY_MONTHLY")}
    worker=SessionNoticeWorker(factory)
    for _ in range(2):
        assert process(worker,p,sender=lambda item:sent.append(item["stream"]))["status"]=="SENT"
    assert not process(worker,p)["processed"]
    restarted=SessionNoticeWorker(factory)
    for _ in range(2):
        assert process(restarted,p,sender=lambda item:pytest.fail("duplicate notification"))["status"]=="SENT"
    assert sent==["NIFTY_WEEKLY","BANKNIFTY_MONTHLY"]
    with factory() as db:
        rows=db.query(IVSessionNotice).all()
        assert len(rows)==2 and all(r.attempts==1 for r in rows)
        assert all(json.loads(r.payload_json)["kind"]=="SESSION_LIVE" for r in rows)


def test_missing_config_does_not_consume_attempts_and_rate_limit_is_respected(factory):
    p=proof()
    worker=SessionNoticeWorker(factory,max_attempts=2)
    for i in range(4):
        assert process(worker,p,now_ns=NS+i*60_000_000_000,configured=False)["status"]=="WAITING_CONFIG"
    now=NS+240_000_000_000
    def limited(_):
        raise TelegramRateLimitError(90)
    result=process(worker,p,now_ns=now,sender=limited)
    assert result["status"]=="RETRY" and result["next_attempt_ns"]==now+90_000_000_000
    assert not process(worker,p,now_ns=now+89_000_000_000)["processed"]
    restarted=SessionNoticeWorker(factory)
    assert process(restarted,p,now_ns=now+90_000_000_000)["status"]=="SENT"
    with factory() as db:
        assert db.get(IVSessionNotice,(WINDOW[0],p["stream"])).attempts==2


def test_readiness_revoked_between_claim_and_send_does_not_consume_attempt(factory):
    worker=SessionNoticeWorker(factory,max_attempts=1)
    p=proof()
    result=process(worker,p,sender=lambda _:pytest.fail("false LIVE"),authorize=lambda *_:None)
    assert result["status"]=="RETRY"
    assert worker.snapshot()["by_stream"][p["stream"]]["attempts"]==0
    assert process(worker,p,now_ns=NS+5_000_000_000)["status"]=="SENT"


def test_ambiguous_send_is_terminal_and_not_repeated(factory):
    p=proof()
    def uncertain(_):
        raise AmbiguousDeliveryError("provider may have accepted")
    worker=SessionNoticeWorker(factory)
    assert process(worker,p,sender=uncertain)["status"]=="UNCERTAIN"
    restarted=SessionNoticeWorker(factory)
    assert process(restarted,p,sender=lambda _:pytest.fail("duplicate"))["status"]=="UNCERTAIN"


def test_concurrent_claim_and_expired_lease_are_fenced(factory):
    p=proof()
    first=SessionNoticeWorker(factory,lease_seconds=5)
    second=SessionNoticeWorker(factory,lease_seconds=5)
    entered=Event(); release=Event(); outcome=[]
    def sender(_):
        entered.set()
        assert release.wait(4)
    thread=Thread(target=lambda:outcome.append(process(first,p,sender=sender)),daemon=True)
    thread.start()
    try:
        assert entered.wait(3)
        assert process(second,p,sender=lambda _:pytest.fail("double dispatch"))["status"]=="IN_FLIGHT"
        assert process(second,p,now_ns=NS+6_000_000_000,sender=lambda _:pytest.fail("expired claim replay"))["status"]=="UNCERTAIN"
    finally:
        release.set()
        thread.join(5)
    assert outcome[0]["status"]=="LEASE_LOST"
    with factory() as db:
        assert db.get(IVSessionNotice,(WINDOW[0],p["stream"])).status=="UNCERTAIN"


def test_runtime_authorizes_only_relevant_connected_group_current_roster_and_heartbeat():
    p=proof(); connected=["3:0"]
    lifecycle=SimpleNamespace(snapshot=lambda **kw:{"shared_websocket":{"connected_groups":connected}})
    runner=SimpleNamespace(readiness_snapshot=lambda:{"enabled":True,"initial_option_bootstrap_done":True},lifecycle=lifecycle)
    rt=IVSkewFlipRuntime(instrument_master=None,shared_runner=runner,clock_ns=lambda:NS,clock_datetime=lambda:NOW)
    rt._started=True
    rt._thread=SimpleNamespace(is_alive=lambda:True)
    rt._last_refresh_ns=NS
    rt._session_notice_proofs={p["stream"]:p}
    authorized=rt._authorize_session_notice(p["stream"],p)
    assert authorized["model_iv_status"]=="DISABLED"
    assert rt._authorize_session_notice(p["stream"],{**p,"roster_tokens":["old"]}) is None
    connected[:]=["3:1","3:2"]
    assert rt._authorize_session_notice(p["stream"],p) is None
    connected[:]=["3:0"]
    rt._last_refresh_ns=NS-60_000_000_000
    assert rt._authorize_session_notice(p["stream"],p) is None


def test_opening_message_branded_and_distinguishes_health_from_entry(monkeypatch):
    p={**proof("BANKNIFTY_MONTHLY"),"model_iv_status":"CONFIG_REQUIRED"}
    captured={}
    monkeypatch.setattr(settings,"TELEGRAM_BOT_TOKEN","token")
    monkeypatch.setattr(settings,"TELEGRAM_CHAT_ID","chat")
    class Response:
        def __enter__(self): return self
        def __exit__(self,*_): return False
        def read(self): return b'{"ok":true}'
    def urlopen(request,timeout):
        captured.update(json.loads(request.data)); return Response()
    monkeypatch.setattr("app.scanner.iv_skew_flip.runtime.urlopen",urlopen)
    IVSkewFlipRuntime._telegram_sender(p)
    msg=captured["text"]
    assert f"<b>{SCANNER_NAME.upper()}</b>" in msg and "SCANNER LIVE" in msg
    assert "BANKNIFTY MONTHLY" in msg and "22/22" in msg
    assert "CONFIG_REQUIRED" in msg and "Orders OFF" in msg
    assert "Readiness only" in msg and "PILOT" in msg


def test_provider_pause_applies_to_both_trade_routes_and_operational_notice(monkeypatch):
    rt=IVSkewFlipRuntime(instrument_master=None,clock_ns=lambda:NS,clock_datetime=lambda:NOW)
    calls=[]
    rt._telegram_outbox=SimpleNamespace(process_one=lambda **kwargs: calls.append(kwargs) or {
        "processed":True,"status":"RETRY","error":"TELEGRAM_RATE_LIMITED","underlying":"NIFTY",
        "next_attempt_ns":NS+90_000_000_000})
    assert rt._process_telegram_outbox(NS)
    assert rt._telegram_pause_until_ns==NS+90_000_000_000
    assert rt._process_telegram_outbox(NS+1_000_000_000)
    assert len(calls)==1


def test_live_runtime_evaluation_builds_and_delivers_independent_notices(factory,monkeypatch):
    frames={key:inputs(key) for key in ("NIFTY_WEEKLY","BANKNIFTY_MONTHLY")}
    connected=["3:0","3:1"]
    runner=SimpleNamespace(
        readiness_snapshot=lambda:{"enabled":True,"initial_option_bootstrap_done":True},
        lifecycle=SimpleNamespace(snapshot=lambda **kw:{"shared_websocket":{"connected_groups":connected}}))
    spots={frame[0].underlying:frame[1] for frame in frames.values()}
    rt=IVSkewFlipRuntime(instrument_master=None,shared_runner=runner,
        spot_feed=SimpleNamespace(spot_snapshot=spots.get),clock_datetime=lambda:NOW,clock_ns=lambda:NS)
    for key,(u,spot,q,snapshot,evaluation) in frames.items():
        rt._option_feeds[key]=SimpleNamespace(snapshot=lambda q=q,**kw:{"expected_contracts":len(q),"available_contracts":len(q)},
            latest_quotes=lambda q=q:q,resolved_universe=lambda u=u:u)
        rt._samplers[key]=SimpleNamespace(configured_expiry=u.expiry,
            snapshot=lambda snapshot=snapshot:snapshot,signal_snapshot=lambda snapshot=snapshot:snapshot)
        rt._early_move_detectors[key]=SimpleNamespace(update=lambda **kw:{"state":"WATCH"})
    evaluations={frame[0].underlying:frame[-1] for frame in frames.values()}
    rt._early_entry_alerts=SimpleNamespace(evaluate=lambda **kw:evaluations[kw["underlying"]],
        watch=lambda *args:None)
    proofs,reasons=rt._evaluate_early_move(NS)
    assert set(proofs)==set(frames) and set(reasons.values())=={"READY"}
    rt._session_notice_proofs=proofs
    rt._session_notice_reasons=reasons
    rt._session_notice_worker=SessionNoticeWorker(factory)
    rt._started=True
    rt._thread=SimpleNamespace(is_alive=lambda:True)
    rt._last_refresh_ns=NS
    sent=[]
    monkeypatch.setattr(settings,"TELEGRAM_CHAT_ID","mock")
    monkeypatch.setattr(settings,"TELEGRAM_BOT_TOKEN","mock")
    monkeypatch.setattr(rt,"_telegram_sender",sent.append)
    rt._process_session_notice(NS)
    rt._process_session_notice(NS)
    rt._process_session_notice(NS)
    assert [p["stream"] for p in sent]==["NIFTY_WEEKLY","BANKNIFTY_MONTHLY"]
    assert all(p["model_iv_status"]=="DISABLED" for p in sent)
    assert set(rt._session_notice_snapshot()["by_stream"])==set(frames)
    monkeypatch.setattr(rt.model_iv_lane, "snapshot", lambda **kw: {
        "status": "RUNNING", "circuit_state": "BACKOFF", "chains": {}})
    assert rt._authorize_session_notice("NIFTY_WEEKLY",proofs["NIFTY_WEEKLY"])["model_iv_status"]=="BACKOFF"


def test_sustained_trade_backlog_does_not_starve_two_readiness_notices(monkeypatch):
    rt = IVSkewFlipRuntime(instrument_master=None, clock_ns=lambda:NS, clock_datetime=lambda:NOW)
    actions=[]
    cycles=[]
    rt._stop=SimpleNamespace(is_set=lambda:len(cycles)>=12,
                             wait=lambda seconds:cycles.append(seconds))
    monkeypatch.setattr(rt, "_process_telegram_outbox", lambda now:actions.append("TRADE") or True)
    monkeypatch.setattr(rt, "_process_session_notice", lambda now:actions.append("NOTICE") or True)
    rt._run_telegram_notifications()
    assert actions==(["TRADE"]*5+["NOTICE"])*2
    assert cycles==[1.0]*12  # never dispatch two messages in one cycle


def test_operational_notice_obeys_shared_provider_pause_even_directly():
    rt = IVSkewFlipRuntime(instrument_master=None, shared_runner=SimpleNamespace(),
                           clock_ns=lambda:NS, clock_datetime=lambda:NOW)
    calls=[]
    rt._session_notice_worker=SimpleNamespace(process_one=lambda **kw:calls.append(kw))
    rt._telegram_pause_until_ns=NS+60_000_000_000
    assert rt._process_session_notice(NS) is False
    assert calls==[]


def test_idle_sender_wakeup_is_only_for_durable_accepted_alert():
    rt = IVSkewFlipRuntime(instrument_master=None, clock_ns=lambda:NS, clock_datetime=lambda:NOW)
    for evaluation in (None, {}, {"accepted_alerts":[{"accepted":False,"event_id":1}]},
                       {"accepted_alerts":[{"accepted":True}]}):
        rt._wake_telegram_for_accepted_alerts(evaluation)
        assert not rt._telegram_wakeup.is_set()
    rt._wake_telegram_for_accepted_alerts({"accepted_alerts":[{"accepted":True,"event_id":17}]})
    assert rt._telegram_wakeup.is_set()


def test_commit_racing_empty_outbox_query_wakes_without_full_poll_delay(monkeypatch):
    rt = IVSkewFlipRuntime(instrument_master=None, clock_ns=lambda:NS, clock_datetime=lambda:NOW)
    attempts, idle_waits, paced = [], [], []
    wake = Event()
    def idle_wait(seconds):
        idle_waits.append((seconds,wake.is_set()))
        # Deterministic race: commit already occurred during the empty query.
        assert wake.is_set()
        return True
    rt._telegram_wakeup = SimpleNamespace(clear=wake.clear,set=wake.set,wait=idle_wait)
    rt._stop = SimpleNamespace(is_set=lambda:bool(paced),wait=lambda seconds:paced.append(seconds))
    def process(now):
        attempts.append(now)
        if len(attempts)==1:
            rt._wake_telegram_for_accepted_alerts({"accepted_alerts":[{"accepted":True,"event_id":18}]})
            return False
        return True
    monkeypatch.setattr(rt,"_process_telegram_outbox",process)
    monkeypatch.setattr(rt,"_process_session_notice",lambda now:False)
    rt._run_telegram_notifications()
    assert len(attempts)==2 and idle_waits==[(1.0,True)] and paced==[1.0]


def test_wakeup_does_not_bypass_provider_pause(monkeypatch):
    rt = IVSkewFlipRuntime(instrument_master=None, clock_ns=lambda:NS, clock_datetime=lambda:NOW)
    rt._telegram_pause_until_ns=NS+60_000_000_000
    rt._telegram_wakeup.set()
    waits=[]
    rt._stop=SimpleNamespace(is_set=lambda:bool(waits),wait=lambda seconds:waits.append(seconds))
    def forbidden(now):
        pytest.fail("provider pause bypassed")
    monkeypatch.setattr(rt,"_process_telegram_outbox",forbidden)
    monkeypatch.setattr(rt,"_process_session_notice",forbidden)
    rt._run_telegram_notifications()
    assert waits==[1.0]


def test_native_alert_latency_diagnostics_do_not_gate_old_observations():
    rt=IVSkewFlipRuntime(instrument_master=None,clock_ns=lambda:NS,clock_datetime=lambda:NOW)
    row=SimpleNamespace(iv_source="ANGEL_ONE",iv=12.0,iv_timestamp_ns=NS-90_000_000_000,
                        source_timestamp_ns=NS-2_000_000_000)
    rt._early_entry_alerts=SimpleNamespace(evaluate=lambda **kw:{"accepted_alerts":[{"accepted":True,"event_id":1}]})
    result=rt._evaluate_native_alert(underlying="NIFTY",sampler_snapshot={"live_samples":[row]},
        now_ns=NS,spot=SpotSnapshot(25000,NS-1_000_000_000),
        futures_context={"market_flow":{"source_timestamp_ns":NS-3_000_000_000}})
    timing=rt._native_alert_timing["NIFTY"]
    assert result["accepted_alerts"][0]["accepted"]
    assert timing["oldest_native_iv_capture_age_ms"]==90000
    assert timing["futures_source_age_ms"]==3000
    assert timing["accepted_alerts"]==1 and timing["age_authorization"]=="DIAGNOSTIC_ONLY"


def test_native_alert_stage_timing_is_paired_and_preserves_unknown_clocks():
    rt = IVSkewFlipRuntime(instrument_master=None,clock_ns=lambda:NS,clock_datetime=lambda:NOW)
    rows = [
        SimpleNamespace(iv_source="ANGEL_ONE",iv=12.0,
                        iv_timestamp_ns=NS-90_000_000_000,
                        source_timestamp_ns=NS-2_000_000_000,
                        sampled_at_ns=NS-1_000_000_000),
        SimpleNamespace(iv_source="ANGEL_ONE",iv=13.0,
                        iv_timestamp_ns=NS-100_000_000,
                        source_timestamp_ns=NS-200_000_000,
                        sampled_at_ns=NS-300_000_000),
        SimpleNamespace(iv_source=None,iv=None,iv_timestamp_ns=None,
                        source_timestamp_ns=NS-100_000_000),
    ]
    rt._early_entry_alerts=SimpleNamespace(evaluate=lambda **kw:{"accepted_alerts":[{"accepted":True,"event_id":7}]})
    result=rt._evaluate_native_alert(underlying="NIFTY",sampler_snapshot={"live_samples":rows},
        now_ns=NS,spot=SpotSnapshot(25000,NS-1_000_000_000))
    assert result["accepted_alerts"][0]["event_id"]==7
    timing=rt._native_alert_timing["NIFTY"]["input_stage_timing"]
    assert timing["native_iv_capture_to_sample"]=={"known":1,"unknown":2,"min_ms":89000,"max_ms":89000}
    assert timing["option_source_to_sample"]=={"known":1,"unknown":2,"min_ms":1000,"max_ms":1000}
    assert timing["sample_to_evaluation"]=={"known":2,"unknown":1,"min_ms":300,"max_ms":1000}


def test_trade_outbox_worker_recovers_health_after_successful_empty_poll(monkeypatch):
    from app.core.config import settings
    rt = IVSkewFlipRuntime(instrument_master=None, clock_ns=lambda: NS, clock_datetime=lambda: NOW)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(rt, "_telegram_chat_id", lambda: "test-chat")
    rt._telegram_delivery = {"status": "ERROR", "last_attempt_ns": NS-1,
                            "last_error": "OperationalError"}
    rt._telegram_outbox = SimpleNamespace(process_one=lambda **kw:
        {"processed": False, "reason": "NO_DUE_NOTIFICATION"})
    assert rt._process_telegram_outbox(NS) is False
    assert rt._telegram_delivery["status"] == "READY"
    assert rt._telegram_delivery["last_error"] is None
    assert rt._telegram_delivery["last_recovered_error"] == "OperationalError"
    assert rt._telegram_delivery["last_attempt_ns"] == NS-1
    assert not rt._telegram_delivery_by_underlying
