"""Model IV integration proof: actual isolated worker data, not live broker I/O."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import os
from threading import Event, Thread, get_ident
from time import monotonic, sleep
from types import SimpleNamespace

import pytest

from app.analytics.model_iv import black_scholes_price
from app.analytics.model_iv_worker import run_model_iv
from app.scanner.iv_skew_flip.engine import DEFAULT_CONFIGS, OptionQuote, _expiry_years
from app.scanner.iv_skew_flip.model_iv_live import (
    LiveModelIVLane, build_request, _validate_result, configured_model_iv_lane,
)
from app.scanner.iv_skew_flip.sampler import SpotSnapshot


NOW = datetime(2026, 12, 9, 5, 0, tzinfo=timezone.utc)
NS = int(NOW.timestamp()*1e9)


def frame(config=DEFAULT_CONFIGS[0], *, spot_shift=0, call_iv=.22, put_iv=.18, ns=NS, expiry=None):
    nifty = config.symbol == "NIFTY"
    atm = (25000 if nifty else 58000) + spot_shift
    step, radius = (50,6) if nifty else (100,5)
    expiry = expiry or ("2026-12-15" if nifty else "2026-12-29")
    spot = SpotSnapshot(atm, ns)
    contracts, quotes, native = [], [], []
    years = _expiry_years(expiry, datetime.fromtimestamp(ns/1e9, tz=timezone.utc))
    for strike in (atm+i*step for i in range(-radius,radius+1)):
        for side in ("CE","PE"):
            token = f"{config.symbol}-{expiry}-{strike}-{side}"
            contract = SimpleNamespace(token=token, strike=strike, option_type=side)
            vol = call_iv if side=="CE" else put_iv
            premium = black_scholes_price(side, atm, strike, years, vol, config.risk_free_rate, config.dividend_yield)
            quote = OptionQuote(config.symbol, expiry, strike, side, ns-90_000_000_000,
                premium, premium*.995, premium*1.005, 1000, 100, token, oi_timestamp_ns=ns-90_000_000_000)
            contracts.append(contract)
            quotes.append(quote)
            native.append(SimpleNamespace(token=token, underlying=config.symbol, expiry=expiry,
                strike=strike, option_type=side, iv=vol*100+.5, iv_source="ANGEL_ONE", iv_input="BROKER_NATIVE",
                iv_timestamp_ns=ns-10_000_000_000, source_timestamp_ns=quote.timestamp_ns))
    universe=SimpleNamespace(underlying=config.symbol, expiry=expiry, expiry_type=config.expiry_type,
        contracts=tuple(contracts), strike_step=step, atm_strike=atm)
    return universe, tuple(quotes), spot, tuple(native)


def wait_for(predicate, timeout=5):
    deadline=monotonic()+timeout
    while monotonic()<deadline:
        if predicate():
            return True
        sleep(.015)
    return bool(predicate())


@pytest.mark.parametrize("config", DEFAULT_CONFIGS)
def test_event_time_model_round_trip_and_native_comparison(config):
    universe, quotes, spot, native=frame(config)
    stream=f"{config.symbol}_{config.expiry_type}"
    request=build_request(stream,config,universe,quotes,spot,NOW,NS,native)
    assert len(request.contracts)==(26 if config.symbol=="NIFTY" else 22)
    assert all(row["source_timestamp_ns"]==NS-90_000_000_000 for row in request.contracts)
    assert all(row["years_to_expiry"]==pytest.approx(_expiry_years(universe.expiry,NOW)) for row in request.contracts)
    assert request.quotes_complete
    solved=_validate_result(request,run_model_iv(request.payload()))
    assert all(row["model_iv"]==pytest.approx(22 if "-CE" in token else 18, abs=1e-4) for token,row in solved.items())
    assert all(item.broker_iv is None for item in quotes)  # never overwrite native fields


def test_model_marks_and_identity_fail_closed_without_quote_age_rejection():
    config=DEFAULT_CONFIGS[0]
    universe, quotes, spot, native=frame()
    modified=(replace(quotes[0],bid=None),replace(quotes[1],bid=100,ask=99),
              replace(quotes[2],timestamp_ns=NS+1),*quotes[3:])
    request=build_request("NIFTY_WEEKLY",config,universe,modified,spot,NOW,NS,native)
    assert len(request.contracts)==23
    assert not request.quotes_complete
    assert [row["model_status"] for row in request.display_rows[:3]]==["INVALID_MARK","INVALID_MARK","MISSING_QUOTE"]
    with pytest.raises(ValueError,match="duplicate"):
        build_request("NIFTY_WEEKLY",config,universe,quotes+(quotes[0],),spot,NOW,NS,native)
    with pytest.raises(ValueError,match="closed"):
        build_request("NIFTY_WEEKLY",config,universe,quotes,spot,NOW+timedelta(days=30),NS,native)
    with pytest.raises(ValueError,match="spot"):
        build_request("NIFTY_WEEKLY",config,universe,quotes,replace(spot,timestamp_ns=NS+1),NOW,NS)


def test_malformed_worker_result_rejected_atomically():
    universe, quotes, spot, native=frame()
    request=build_request("NIFTY_WEEKLY",DEFAULT_CONFIGS[0],universe,quotes,spot,NOW,NS,native)
    result=run_model_iv(request.payload())
    result["results"][0]["contract_id"]="foreign"
    with pytest.raises(ValueError,match="identity"):
        _validate_result(request,result)
    result=run_model_iv(request.payload())
    result["results"][0]["model_price"]+=10
    with pytest.raises(ValueError,match="numerical"):
        _validate_result(request,result)
    result=run_model_iv(request.payload())
    result["results"][0]["source_timestamp_ns"]+=1
    with pytest.raises(ValueError,match="identity"):
        _validate_result(request,result)


def _offer(lane, *, config=DEFAULT_CONFIGS[0], **kwargs):
    universe, quotes, spot, native=frame(config,**kwargs)
    lane.offer(f"{config.symbol}_{config.expiry_type}",config,universe,quotes,spot,
               datetime.fromtimestamp(spot.timestamp_ns/1e9,tz=timezone.utc),spot.timestamp_ns,native)
    return universe, quotes, spot, native


class FakeClient:
    def __init__(self):
        self.calls=[]
        self.results={}
    def submit_with_result(self,payload):
        job=str(len(self.calls))
        self.calls.append(get_ident())
        self.results[job]=run_model_iv(payload)
        return job
    def request_result(self,job_id,**kwargs):
        return {"status":"READY","value":self.results[job_id]}


def test_results_are_computed_off_refresh_thread_deduplicated_and_independent():
    client=FakeClient()
    lane=LiveModelIVLane(client)
    lane.start()
    try:
        _offer(lane)
        _offer(lane,config=DEFAULT_CONFIGS[1])
        assert wait_for(lambda:lane.snapshot()["completed"]==2)
        snapshot=lane.snapshot()
        for stream in ("NIFTY_WEEKLY","BANKNIFTY_MONTHLY"):
            chain=snapshot["chains"][stream]
            assert chain["status"]=="LIVE"
            assert chain["model_signal_ready"] and chain["model_skew_direction"]=="BULLISH"
            assert chain["source_agreement"]=="AGREE"
            assert chain["model_skew_points"]==pytest.approx(4,abs=1e-4)
            assert all(row["model_minus_broker_iv_points"]==pytest.approx(-.5,abs=1e-4) for row in chain["metrics"])
        assert snapshot["authorizes_alerts"] is snapshot["orders_enabled"] is False
        assert all(owner!=get_ident() for owner in client.calls)
        _offer(lane) # unchanged frame cannot produce extra work or a new flip
        sleep(.15)
        assert len(client.calls)==2
        lane.invalidate("NIFTY_WEEKLY","ROTATED")
        assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"] is False
        assert lane.snapshot()["chains"]["BANKNIFTY_MONTHLY"]["model_signal_ready"] is True
    finally:
        lane.stop()



def test_busy_model_lock_never_blocks_refresh_or_publish_stale_signal():
    lane = LiveModelIVLane(FakeClient())
    _offer(lane)
    generation, request = lane._pending["NIFTY_WEEKLY"]
    lane._finish(generation, request, run_model_iv(request.payload()))
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
    # Deliberately hold the model lock even while another thread offers,
    # invalidates and snapshots. Native refresh must finish before release.
    finished = Event()
    outputs = []
    def refresh():
        _offer(lane, ns=NS+1_000_000_000)
        outputs.append(lane.snapshot(compact=True))
        lane.invalidate("BANKNIFTY_MONTHLY", "ROSTER_CHANGED")
        finished.set()
    with lane._lock:
        producer = Thread(target=refresh, daemon=True)
        producer.start()
        assert finished.wait(1), "native producer waited behind model lock"
        assert not outputs[0]["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
    producer.join(1)
    lane._finish(generation, request, run_model_iv(request.payload()))
    snap = lane.snapshot()
    assert not snap["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
    assert snap["chains"]["BANKNIFTY_MONTHLY"]["reason"] == "ROSTER_CHANGED"
    assert snap["refresh_contention_deferrals"] == 2
    # Source watermarks from accepted data remain intact after a busy frame.
    _offer(lane, ns=NS-1_000_000_000)
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["reason"] == "SOURCE_SEQUENCE_REGRESSION"


def test_slow_model_job_does_not_orphan_on_new_frames():
    class Slow(FakeClient):
        def __init__(self):
            super().__init__()
            self.entered = Event()
            self.release = Event()
        def request_result(self, job_id, **kwargs):
            self.entered.set()
            if not self.release.is_set():
                return {"status": "PENDING"}
            return super().request_result(job_id, **kwargs)
    client = Slow()
    lane = LiveModelIVLane(client)
    lane.start()
    try:
        _offer(lane)
        assert client.entered.wait(2)
        for i in range(1, 21):
            _offer(lane, ns=NS+i*1_000_000_000)
            _offer(lane, config=DEFAULT_CONFIGS[1], ns=NS+i*1_000_000_000)
        sleep(.3)
        assert len(client.calls) == 1
        assert len(lane._pending) <= 2
        assert not lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
        client.release.set()
        assert wait_for(lambda: lane.snapshot()["completed"] == 2)
        assert len(client.calls) == 3
        assert lane.snapshot()["superseded"] >= 1
    finally:
        client.release.set()
        lane.stop()


def test_unavailable_transport_backoff_is_bounded_and_recovers_latest_frames():
    class Recovering(FakeClient):
        def __init__(self):
            super().__init__()
            self.attempts = 0
            self.available = False
        def submit_with_result(self, payload):
            self.attempts += 1
            if not self.available:
                return None
            return super().submit_with_result(payload)
    client = Recovering()
    lane = LiveModelIVLane(client)
    lane.start()
    try:
        _offer(lane)
        assert wait_for(lambda: lane.snapshot()["transport_backoffs"] == 1)
        for i in range(1, 21):
            _offer(lane, ns=NS+i*1_000_000_000)
            _offer(lane, config=DEFAULT_CONFIGS[1], ns=NS+i*1_000_000_000)
        snap = lane.snapshot()
        assert snap["circuit_state"] == "BACKOFF"
        assert not snap["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
        assert len(lane._pending) <= 2
        assert client.attempts == 1
        client.available = True
        assert wait_for(lambda: lane.snapshot()["completed"] == 2)
        assert lane.snapshot()["circuit_state"] == "AVAILABLE"
        assert len(client.calls) == 2
    finally:
        lane.stop()

def test_roster_generation_and_exact_atm_baseline_fence_a_b_a():
    lane=LiveModelIVLane(FakeClient())
    _offer(lane,call_iv=.18,put_iv=.22)
    old_gen,old_request=lane._pending["NIFTY_WEEKLY"]
    _offer(lane,spot_shift=50,ns=NS+1_000_000_000)
    _offer(lane,call_iv=.18,put_iv=.22,ns=NS+2_000_000_000)
    gen,request=lane._pending["NIFTY_WEEKLY"]
    lane._finish(old_gen,old_request,run_model_iv(old_request.payload()))
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["status"]=="CALCULATING"
    lane._finish(gen,request,run_model_iv(request.payload()))
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_flip_direction"] is None
    _offer(lane,call_iv=.22,put_iv=.18,ns=NS+3_000_000_000)
    gen,request=lane._pending["NIFTY_WEEKLY"]
    lane._finish(gen,request,run_model_iv(request.payload()))
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_flip_direction"]=="BULLISH"
    _offer(lane,call_iv=.18,put_iv=.22,ns=NS+1_000_000_000)
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["reason"]=="SOURCE_SEQUENCE_REGRESSION"


def test_config_requires_explicit_dedicated_service_without_local_fallback():
    lane=configured_model_iv_lane(SimpleNamespace(IV_MODEL_IV_ENABLED=True,
        IV_MODEL_IV_SERVER_UID=None,IV_MODEL_IV_SOCKET_PATH="/run/algo-analytics/ingress.sock"))
    assert lane.snapshot()["status"]=="CONFIG_REQUIRED"
    assert lane.client is None
    assert lane.snapshot()["authorizes_alerts"] is False


def test_config_rejects_same_process_uid(monkeypatch):
    monkeypatch.setattr("app.scanner.iv_skew_flip.model_iv_live.geteuid", lambda: 1001)
    lane = configured_model_iv_lane(SimpleNamespace(IV_MODEL_IV_ENABLED=True,
        IV_MODEL_IV_SERVER_UID=1001, IV_MODEL_IV_SOCKET_PATH="/run/algo-analytics/ingress.sock"))
    assert lane.snapshot()["status"] == "CONFIG_REQUIRED"
    assert lane.client is None


def test_real_unix_service_spawned_worker_roundtrip_full_locked_rosters(tmp_path):
    import socket
    if not hasattr(socket,"SOCK_SEQPACKET") or not hasattr(socket,"SO_PEERCRED"):
        pytest.skip("Linux Unix IPC required")
    try:
        probe=socket.socket(socket.AF_UNIX,socket.SOCK_SEQPACKET)
    except PermissionError:
        pytest.skip("local kernel denies Unix seqpacket sockets; real IPC gate runs on Linux CI")
    else:
        probe.close()
    from app.analytics.isolated_process_supervisor import AnalyticsProcessBudget, IsolatedAnalyticsProcessSupervisor
    from app.analytics.unix_ipc import UnixAnalyticsClient, UnixAnalyticsServer
    from app.analytics.service import AnalyticsUnixService
    path=str(tmp_path/"model.sock")
    server=UnixAnalyticsServer(path,allowed_client_uid=os.getuid(),max_message_bytes=65536)
    supervisor=IsolatedAnalyticsProcessSupervisor("app.analytics.model_iv_worker:run_model_iv",
        enabled=True,budget=AnalyticsProcessBudget(queue_capacity=4,result_capacity=4,
            max_payload_bytes=65536,max_result_bytes=65536,restart_limit=0,memory_limit_bytes=1024*1024*1024))
    service=AnalyticsUnixService(server,supervisor,result_delivery_enabled=True)
    stop=Event(); errors=[]
    def serve():
        try: service.serve(stop)
        except BaseException as exc: errors.append(exc)
    owner=Thread(target=serve,daemon=True); owner.start()
    client=UnixAnalyticsClient(path,expected_server_uid=os.getuid(),max_message_bytes=65536)
    lane=LiveModelIVLane(client,timeout_seconds=3)
    try:
        assert wait_for(lambda:server._socket is not None), errors
        lane.start()
        _offer(lane)
        _offer(lane,config=DEFAULT_CONFIGS[1])
        assert wait_for(lambda:lane.snapshot()["completed"]==2,timeout=8),lane.snapshot()
        assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["valid_contracts"]==26
        assert lane.snapshot()["chains"]["BANKNIFTY_MONTHLY"]["valid_contracts"]==22
        snap=service.snapshot()
        assert snap["admitted"]==2 and snap["results_ok"]==2
        assert snap["rejected"]==0
    finally:
        lane.stop(); stop.set(); owner.join(5)
    assert not errors and not owner.is_alive()


def test_spawned_model_worker_result_delivery_correlations_without_socket():
    from app.analytics.isolated_process_supervisor import AnalyticsProcessBudget, IsolatedAnalyticsProcessSupervisor
    from app.analytics.service import AnalyticsUnixService
    universe,quotes,spot,native=frame()
    request=build_request("NIFTY_WEEKLY",DEFAULT_CONFIGS[0],universe,quotes,spot,NOW,NS,native)
    supervisor=IsolatedAnalyticsProcessSupervisor("app.analytics.model_iv_worker:run_model_iv",
        enabled=True,budget=AnalyticsProcessBudget(queue_capacity=1,result_capacity=2,job_wall_timeout_seconds=5,
            memory_limit_bytes=1024*1024*1024,max_payload_bytes=65536,max_result_bytes=65536,restart_limit=0))
    service=AnalyticsUnixService(None,supervisor,result_delivery_enabled=True)
    assert supervisor.start()
    try:
        message={"version":2,"operation":"submit","job_id":"model-frame-a","payload":request.payload()}
        service._admit_message(message)
        assert service._read_delivery("model-frame-a")=={"status":"PENDING"}
        service._admit_message(message) # duplicate cannot replace original
        # Even a different client ID or legacy envelope cannot queue behind
        # an accepted live job whose caller might have timed out/restarted.
        service._admit_message({**message, "job_id": "model-frame-b"})
        assert service._read_delivery("model-frame-b") == {"status": "REJECTED"}
        service._admit_message({"version": 1, "job_id": "legacy-busy", "payload": request.payload()})
        assert service.snapshot()["live_model_in_flight"] == 1
        def done():
            service._drain_results()
            return service._read_delivery("model-frame-a")["status"]=="READY"
        assert wait_for(done)
        response=service._read_delivery("model-frame-a")
        assert len(_validate_result(request,response["value"]))==26
        assert service._read_delivery("foreign")=={"status":"UNKNOWN"}
        assert service.snapshot()["admitted"]==1
        assert service.snapshot()["rejected"]==3
        assert service.snapshot()["live_model_in_flight"] == 0
        # v1 jobs retain no client-visible result; existing producer unaffected.
        service._admit_message({"version":1,"job_id":"legacy","payload":request.payload()})
        def legacy_done():
            service._drain_results()
            return service.snapshot()["results_ok"]==2
        assert wait_for(legacy_done)
        assert service._read_delivery("legacy")=={"status":"UNKNOWN"}
        service._retain_delivery("b",{"status":"FAILED"})
        service._retain_delivery("c",{"status":"REJECTED"})
        assert service._read_delivery("model-frame-a")=={"status":"UNKNOWN"}
        assert len(service._delivery_results)==2
    finally:
        supervisor.stop()


def test_runtime_produces_model_signals_when_native_greeks_unavailable():
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
    universe,quotes,spot,native=frame()
    class Spot:
        def spot_snapshot(self,symbol):
            return spot if symbol=="NIFTY" else None
        def snapshot(self):
            return {}
    class Feed:
        def snapshot(self,**kwargs):
            return {"expected_contracts":26,"available_contracts":26}
        def latest_quotes(self):
            return quotes
        def resolved_universe(self):
            return universe
    class Sampler:
        configured_expiry=universe.expiry
        def snapshot(self):
            return self.signal_snapshot()
        def signal_snapshot(self):
            return {"status":"LIVE","live_samples":(),"raw_live_metrics":()}
    lane=LiveModelIVLane(FakeClient())
    runtime=IVSkewFlipRuntime(instrument_master=SimpleNamespace(),spot_feed=Spot(),
        model_iv_lane=lane,clock_ns=lambda:NS,clock_datetime=lambda:NOW)
    runtime._option_feeds["NIFTY_WEEKLY"]=Feed()
    runtime._samplers["NIFTY_WEEKLY"]=Sampler()
    runtime._early_entry_alerts=SimpleNamespace(evaluate=lambda **kwargs:None,watch=lambda *args:None)
    runtime._early_move_detectors["NIFTY_WEEKLY"]=SimpleNamespace(update=lambda **kw:{"state":"WATCH","signals_allowed":False})
    lane.start()
    try:
        runtime._evaluate_early_move(NS)
        assert wait_for(lambda:lane.snapshot()["completed"]==1)
        model=lane.snapshot()["chains"]["NIFTY_WEEKLY"]
        assert model["model_signal_ready"] is True and model["model_skew_direction"]=="BULLISH"
        assert model["source_agreement"]=="UNAVAILABLE"
        runtime._evaluate_symbol("NIFTY_WEEKLY",DEFAULT_CONFIGS[0],NOW,NS)
        assert runtime._signals["NIFTY_WEEKLY"]["signals_allowed"] is False
        assert runtime._signals["NIFTY_WEEKLY"]["data_ready"] is False
        runtime._invalidate_stream_signals("NIFTY_WEEKLY",DEFAULT_CONFIGS[0],"ROSTER_CHANGED")
        assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"] is False
    finally:
        lane.stop()


def test_native_comparison_revision_exact_quote_provenance_and_no_duplicate_flip():
    config = DEFAULT_CONFIGS[0]
    u, q, spot, native = frame(config)
    lane = LiveModelIVLane(FakeClient())
    lane.offer("NIFTY_WEEKLY", config, u, q, spot, NOW, NS, native)
    gen, request = lane._pending["NIFTY_WEEKLY"]
    lane._finish(gen, request, run_model_iv(request.payload()))
    initial = lane.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert initial["source_agreement"] == "AGREE"
    # Broker-native diagnostics change without a new price or spot frame.
    revised = tuple(SimpleNamespace(**{**vars(row), "iv": row.iv+1,
        "iv_timestamp_ns": row.iv_timestamp_ns+1}) for row in native)
    lane.offer("NIFTY_WEEKLY", config, u, q, spot, NOW, NS, revised)
    rev_gen, rev_request = lane._pending["NIFTY_WEEKLY"]
    assert rev_gen > gen and rev_request.pricing_key == request.pricing_key
    lane._finish(rev_gen, rev_request, run_model_iv(rev_request.payload()))
    snap = lane.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert snap["model_flip_direction"] is None
    assert all(row["model_minus_broker_iv_points"] == pytest.approx(-1.5, abs=1e-4)
               for row in snap["metrics"])
    wrong_frame = SimpleNamespace(**{**vars(revised[0]), "source_timestamp_ns": q[0].timestamp_ns+1,
                                      "iv_timestamp_ns": NS-1, "iv": 99})
    nonnative = SimpleNamespace(**{**vars(revised[0]), "iv_input": "MODEL", "iv_timestamp_ns": NS-1, "iv": 99})
    req = build_request("NIFTY_WEEKLY", config, u, q, spot, NOW, NS, revised+(wrong_frame,nonnative))
    assert req.display_rows[0]["broker_iv"] == revised[0].iv
    conflict = SimpleNamespace(**{**vars(revised[0]), "iv": 99})
    req = build_request("NIFTY_WEEKLY", config, u, q, spot, NOW, NS, revised+(conflict,))
    assert req.display_rows[0]["broker_iv"] is None


def test_unfinished_atm_transition_clears_flip_baseline_before_a_b_a():
    lane = LiveModelIVLane(FakeClient())
    config = DEFAULT_CONFIGS[0]
    universe, quotes, spot, native = frame(config, call_iv=.18, put_iv=.22)
    lane.offer("NIFTY_WEEKLY", config, universe, quotes, spot, NOW, NS, native)
    generation, request = lane._pending["NIFTY_WEEKLY"]
    lane._finish(generation, request, run_model_iv(request.payload()))
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
    # Same roster but spot has moved to adjacent ATM; incomplete frame never
    # finishes. Returning to A cannot resurrect its pre-handover flip baseline.
    lane.offer("NIFTY_WEEKLY", config, universe, quotes, replace(spot, price=spot.price+50,
        timestamp_ns=NS+1_000_000_000), NOW+timedelta(seconds=1), NS+1_000_000_000, native)
    _offer(lane, call_iv=.22, put_iv=.18, ns=NS+2_000_000_000)
    generation, request = lane._pending["NIFTY_WEEKLY"]
    lane._finish(generation, request, run_model_iv(request.payload()))
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_flip_direction"] is None


def test_coalesced_busy_frames_preserve_sequence_watermark():
    lane=LiveModelIVLane(FakeClient())
    _offer(lane)
    with lane._lock:
        _offer(lane, ns=NS+3_000_000_000)
        _offer(lane, ns=NS+2_000_000_000)
    snap=lane.snapshot()["chains"]["NIFTY_WEEKLY"]
    assert snap["reason"]=="SOURCE_SEQUENCE_REGRESSION"
    assert not snap["model_signal_ready"] and "NIFTY_WEEKLY" not in lane._pending
    _offer(lane, ns=NS+2_000_000_000)
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["reason"]=="SOURCE_SEQUENCE_REGRESSION"
    _offer(lane, ns=NS+4_000_000_000)
    generation, request=lane._pending["NIFTY_WEEKLY"]
    lane._finish(generation, request, run_model_iv(request.payload()))
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]


def test_identical_busy_frame_does_not_force_duplicate_compute():
    lane=LiveModelIVLane(FakeClient())
    _offer(lane)
    gen, request=lane._pending["NIFTY_WEEKLY"]
    lane._pending.pop("NIFTY_WEEKLY")
    lane._finish(gen, request, run_model_iv(request.payload()))
    with lane._lock:
        _offer(lane)
        assert lane.snapshot(compact=True)["chains"]["NIFTY_WEEKLY"]["model_signal_ready"] is False
    assert lane.snapshot()["chains"]["NIFTY_WEEKLY"]["model_signal_ready"]
    assert "NIFTY_WEEKLY" not in lane._pending
    assert lane._generation["NIFTY_WEEKLY"]==gen


def test_actual_model_service_watchdog_releases_job_slot_and_recovers():
    import signal
    from app.analytics.isolated_process_supervisor import AnalyticsProcessBudget, IsolatedAnalyticsProcessSupervisor
    from app.analytics.service import AnalyticsUnixService
    u,q,spot,native=frame()
    request=build_request("NIFTY_WEEKLY",DEFAULT_CONFIGS[0],u,q,spot,NOW,NS,native)
    supervisor=IsolatedAnalyticsProcessSupervisor("app.analytics.model_iv_worker:run_model_iv",
        enabled=True,budget=AnalyticsProcessBudget(queue_capacity=1,result_capacity=4,
            memory_limit_bytes=1024*1024*1024,max_payload_bytes=65536,max_result_bytes=65536,
            job_wall_timeout_seconds=.4,restart_limit=1,restart_backoff_seconds=0))
    service=AnalyticsUnixService(None,supervisor,result_delivery_enabled=True)
    assert supervisor.start()
    try:
        first=supervisor._process
        # Pause only this synthetic child (never the actual server/runner).
        os.kill(first.pid,signal.SIGSTOP)
        message={"version":2,"operation":"submit","job_id":"wedged","payload":request.payload()}
        service._admit_message(message)
        assert service._read_delivery("wedged")=={"status":"PENDING"}
        service._admit_message({**message,"job_id":"second"})
        assert service._read_delivery("second")=={"status":"REJECTED"}
        sleep(.45)
        assert supervisor.recover_if_needed()
        assert not first.is_alive()
        service._drain_results()
        assert service._read_delivery("wedged")=={"status":"FAILED"}
        assert service.snapshot()["live_model_in_flight"]==0
        assert service.snapshot()["results_unknown"]==1
        service._admit_message({**message,"job_id":"recovered"})
        def settled():
            service._drain_results()
            return service._read_delivery("recovered")["status"]=="READY"
        assert wait_for(settled)
        assert len(_validate_result(request,service._read_delivery("recovered")["value"]))==26
        assert service.snapshot()["results_ok"]==1
        assert service.snapshot()["admitted"]==2
        assert service.snapshot()["live_model_in_flight"]==0
    finally:
        supervisor.stop(timeout=.1)


def test_shared_model_failure_revokes_other_chain_until_its_own_recovery():
    lane = LiveModelIVLane(FakeClient())
    for config in DEFAULT_CONFIGS:
        _offer(lane, config=config)
        stream = f"{config.symbol}_{config.expiry_type}"
        generation, request = lane._pending.pop(stream)
        lane._finish(generation, request, run_model_iv(request.payload()))
    assert all(row["model_signal_ready"] for row in lane.snapshot()["chains"].values())
    # A new NIFTY frame fails while BANKNIFTY still has a published result.
    _offer(lane, ns=NS+1_000_000_000)
    generation, request = lane._pending.pop("NIFTY_WEEKLY")
    reason = lane._finish(generation, request, reason="ANALYTICS_TRANSPORT_ERROR")
    lane._record_outcome(reason)
    snap = lane.snapshot()
    assert snap["circuit_state"] == "BACKOFF"
    bank = snap["chains"]["BANKNIFTY_MONTHLY"]
    assert bank["status"] == "UNAVAILABLE"
    assert bank["reason"] == "SHARED_ANALYTICS_FAILURE"
    assert bank["model_signal_ready"] is False
    assert bank["model_skew_direction"] is None and bank["model_flip_direction"] is None
    assert bank["valid_contracts"] == 0 and bank["metrics"] == []
    # Recovery of NIFTY must not resurrect the old BANKNIFTY result.
    lane._record_outcome(None)
    assert lane.snapshot()["chains"]["BANKNIFTY_MONTHLY"]["status"] == "UNAVAILABLE"
    # An identical BANKNIFTY frame is admitted rather than deduplicated.
    _offer(lane, config=DEFAULT_CONFIGS[1])
    generation, request = lane._pending.pop("BANKNIFTY_MONTHLY")
    lane._finish(generation, request, run_model_iv(request.payload()))
    bank = lane.snapshot()["chains"]["BANKNIFTY_MONTHLY"]
    assert bank["status"] == "LIVE" and bank["model_signal_ready"]
    assert bank["model_flip_direction"] is None


def test_shared_model_failure_preserves_pending_other_index_and_watermarks():
    lane = LiveModelIVLane(FakeClient())
    _offer(lane, config=DEFAULT_CONFIGS[1])
    pending = lane._pending["BANKNIFTY_MONTHLY"]
    stamps = dict(lane._source_watermarks["BANKNIFTY_MONTHLY"])
    lane._record_outcome("ANALYTICS_JOB_FAILED")
    assert lane._pending["BANKNIFTY_MONTHLY"] == pending
    assert lane._source_watermarks["BANKNIFTY_MONTHLY"] == stamps
    assert lane.snapshot()["chains"]["BANKNIFTY_MONTHLY"]["status"] == "BACKOFF"


@pytest.mark.parametrize("config", DEFAULT_CONFIGS)
def test_per_stream_full_completion_evidence_is_historical_not_readiness(config):
    lane = LiveModelIVLane(FakeClient())
    stream = f"{config.symbol}_{config.expiry_type}"
    other = next(key for key in lane.snapshot()["chains"] if key != stream)
    _offer(lane, config=config)
    gen, request = lane._pending.pop(stream)
    lane._finish(gen, request, run_model_iv(request.payload()))
    evidence = lane.snapshot(compact=True)["completion_evidence"]
    expected = 26 if config.symbol == "NIFTY" else 22
    assert evidence[stream]["completed"] == evidence[stream]["full_completed"] == 1
    assert evidence[stream]["last_full_result"]["valid_contracts"] == expected
    assert evidence[other]["completed"] == 0
    assert evidence[other]["last_full_result"] is None
    _offer(lane, config=config, ns=NS+1_000_000_000)
    snap = lane.snapshot(compact=True)
    assert snap["chains"][stream]["status"] == "CALCULATING"
    assert not snap["chains"][stream]["model_signal_ready"]
    assert snap["completion_evidence"] == evidence
    lane._finish(gen, request, run_model_iv(request.payload()))  # superseded
    assert lane.snapshot()["completion_evidence"] == evidence
    lane.invalidate(stream, "OPTION_ROSTER_HANDOVER")
    lane._record_outcome("ANALYTICS_TRANSPORT_ERROR")
    snap = lane.snapshot()
    assert not snap["chains"][stream]["model_signal_ready"]
    assert snap["completion_evidence"] == evidence
    # No alias into the internal historical metadata and no blocking fallback.
    snap["completion_evidence"][stream]["last_full_result"]["valid_contracts"] = 0
    assert lane.snapshot()["completion_evidence"] == evidence
    with lane._lock:
        assert lane.snapshot(compact=True)["completion_evidence"] is None


def test_partial_model_result_does_not_count_as_full_completion():
    lane = LiveModelIVLane(FakeClient())
    config = DEFAULT_CONFIGS[0]
    universe, quotes, spot, native = frame(config)
    quotes = (replace(quotes[0], bid=None), *quotes[1:])
    lane.offer("NIFTY_WEEKLY", config, universe, quotes, spot, NOW, NS, native)
    gen, request = lane._pending.pop("NIFTY_WEEKLY")
    lane._finish(gen, request, run_model_iv(request.payload()))
    snap = lane.snapshot()
    assert snap["chains"]["NIFTY_WEEKLY"]["status"] == "PARTIAL"
    assert snap["completion_evidence"]["NIFTY_WEEKLY"] == {
        "completed": 1, "full_completed": 0, "last_full_result": None,
    }
