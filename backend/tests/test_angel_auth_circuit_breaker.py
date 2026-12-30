from __future__ import annotations

from datetime import datetime
from threading import Barrier, Event, RLock
import time
from zoneinfo import ZoneInfo

import pytest
from requests.exceptions import ConnectTimeout

from app.algo.auth import AngelOneAuth, classify_angel_error, sanitize_angel_error
from app.core.exceptions import TradingAppException
from app.market_data.common_strategy_feed import SharedIndexOnlyWebSocketManager
from app.market_data.common_websocket import (
    SocketGroup,
    _is_regular_trading_window,
    _nse_session_decision,
    apply_shared_broker_cooldown,
    shared_broker_cooldown_remaining,
)
from app.market_data.contracts import InstrumentKey, InstrumentType, OptionType
from app.market_data.registry import InstrumentDescriptor, InstrumentRegistry
from app.market_data.websocket import MarketDataWebSocket
import app.market_data.common_websocket as common_ws

IST = ZoneInfo("Asia/Kolkata")


def _new_test_auth(*, clock, is_market_open: bool = True) -> AngelOneAuth:
    auth = object.__new__(AngelOneAuth)
    auth.api_key = "test-api-key-secret"
    auth.client_id = "TESTCLIENT123"
    auth.password = "super-secret-pin"
    auth.totp_secret = "JBSWY3DPEHPK3PXP"
    auth.smart_api = None
    auth.session_data = None
    auth.is_logged_in = False
    auth._state_lock = RLock()
    auth._session_obtained_at = 0.0
    auth._force_fresh_session = False
    auth._init_circuit_state()
    auth._clock = clock
    auth._jitter_fn = lambda a, b: 0.0
    auth._is_market_open_fn = lambda: is_market_open
    return auth


def test_concurrent_login_attempts_coalesce_into_single_sdk_call(monkeypatch):
    now = [100.0]
    auth = _new_test_auth(clock=lambda: now[0], is_market_open=True)
    entered = Event()
    release = Event()
    calls = []

    class FakeSmartConnect:
        def __init__(self, api_key):
            self.api_key = api_key

        def generateSession(self, client_id, password, totp):
            calls.append((client_id, totp))
            entered.set()
            assert release.wait(timeout=3.0)
            return {
                "status": True,
                "data": {
                    "clientcode": client_id,
                    "jwtToken": "jwt-123",
                    "feedToken": "feed-123",
                    "refreshToken": "ref-123",
                },
            }

    monkeypatch.setattr("app.algo.auth.SmartConnect", FakeSmartConnect)

    results = []
    errors = []
    barrier = Barrier(6)

    def worker():
        barrier.wait()
        try:
            results.append(auth.ensure_session_fresh(3600.0))
        except Exception as exc:
            errors.append(exc)

    import threading

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    assert entered.wait(timeout=2.0)
    time.sleep(0.05)
    release.set()
    for t in threads:
        t.join(timeout=3.0)

    assert not errors
    assert len(calls) == 1
    assert len(results) == 6
    snap = auth.circuit_snapshot()
    assert snap["state"] == "CLOSED"
    assert snap["login_attempts"] == 1
    assert snap["login_successes"] == 1
    assert snap["coalesced_waiters"] == 5


def test_persistent_tcp_timeout_opens_circuit_backs_off_and_recovers(monkeypatch):
    now = [1000.0]
    auth = _new_test_auth(clock=lambda: now[0], is_market_open=True)
    auth._jitter_fn = lambda a, b: 0.1  # 10% deterministic jitter
    should_succeed = [False]
    sdk_calls = []

    class FakeSmartConnect:
        def __init__(self, api_key):
            self.api_key = api_key

        def generateSession(self, client_id, password, totp):
            sdk_calls.append(now[0])
            if not should_succeed[0]:
                raise ConnectTimeout(
                    "HTTPSConnectionPool(host='apiconnect.angelone.in', port=443): "
                    f"Request: {{'clientcode': '{client_id}', 'password': '{password}', 'totp': '{totp}'}} "
                    "Connection to apiconnect.angelone.in timed out."
                )
            return {
                "status": True,
                "data": {
                    "clientcode": client_id,
                    "jwtToken": "jwt-ok",
                    "feedToken": "feed-ok",
                    "refreshToken": "ref-ok",
                },
            }

    monkeypatch.setattr("app.algo.auth.SmartConnect", FakeSmartConnect)

    # Failure 1 -> 30s * 1.1 = 33s cooldown
    with pytest.raises(TradingAppException) as exc_info:
        auth.login()
    assert exc_info.value.name == "LoginError"
    msg = str(exc_info.value.message)
    assert "NETWORK_CONNECT_TIMEOUT" in msg
    assert "super-secret-pin" not in msg
    assert "TESTCLIENT123" not in msg
    assert "JBSWY3DPEHPK3PXP" not in msg

    snap1 = auth.circuit_snapshot()
    assert snap1["state"] == "OPEN"
    assert snap1["consecutive_failures"] == 1
    assert snap1["cooldown_remaining_seconds"] == pytest.approx(33.0, abs=0.01)

    # Calls while OPEN are suppressed without touching SmartConnect
    for _ in range(5):
        with pytest.raises(TradingAppException) as open_exc:
            auth.ensure_session_fresh(3600.0)
        assert open_exc.value.name == "AngelAuthCircuitOpen"
    assert len(sdk_calls) == 1
    assert auth.circuit_snapshot()["suppressed_attempts"] == 5

    # Advance past first cooldown -> Failure 2 -> 60s * 1.1 = 66s cooldown
    now[0] += 33.1
    with pytest.raises(TradingAppException):
        auth.login()
    assert len(sdk_calls) == 2
    snap2 = auth.circuit_snapshot()
    assert snap2["consecutive_failures"] == 2
    assert snap2["cooldown_remaining_seconds"] == pytest.approx(66.0, abs=0.01)

    # Connectivity returns after second cooldown -> probe succeeds and resets circuit
    now[0] += 66.1
    should_succeed[0] = True
    res = auth.ensure_session_fresh(3600.0)
    assert res["status"] == "success"
    assert len(sdk_calls) == 3
    snap3 = auth.circuit_snapshot()
    assert snap3["state"] == "CLOSED"
    assert snap3["consecutive_failures"] == 0
    assert snap3["login_successes"] == 1

    # Valid session is reused without new login calls
    assert auth.ensure_session_fresh(3600.0)["message"] == "Session still fresh"
    assert len(sdk_calls) == 3


def test_closed_market_and_holiday_use_slower_cooldown_and_window_gate():
    # 2026-12-25 is an NSE holiday; 2026-12-26 is Saturday; 2026-12-24 10:00 IST is open
    christmas = datetime(2026, 12, 25, 11, 0, tzinfo=IST)
    saturday = datetime(2026, 12, 26, 11, 0, tzinfo=IST)
    thursday_open = datetime(2026, 12, 24, 10, 0, tzinfo=IST)

    assert _is_regular_trading_window(christmas) is False
    assert _is_regular_trading_window(saturday) is False
    assert _is_regular_trading_window(thursday_open) is True
    assert _nse_session_decision(christmas).next_open_ns is not None

    now = [500.0]
    auth = _new_test_auth(clock=lambda: now[0], is_market_open=False)
    auth._smart_fail = True

    class FailingSmartConnect:
        def __init__(self, api_key):
            pass

        def generateSession(self, client_id, password, totp):
            raise ConnectTimeout("timed out")

    import app.algo.auth as auth_mod

    orig = auth_mod.SmartConnect
    auth_mod.SmartConnect = FailingSmartConnect
    try:
        with pytest.raises(TradingAppException):
            auth.login()
    finally:
        auth_mod.SmartConnect = orig

    snap = auth.circuit_snapshot()
    assert snap["state"] == "OPEN"
    # Closed-market base cooldown is 300s (much slower than 30s)
    assert snap["cooldown_remaining_seconds"] == pytest.approx(300.0, abs=0.01)


@pytest.mark.parametrize("totp", ["429123", "142912", "123429", "429429"])
def test_tcp_timeout_with_429_substring_in_totp_does_not_trigger_broker_cooldown(totp):
    exc = ConnectTimeout(f"Request: {{'totp': '{totp}'}} Connection timed out")
    assert classify_angel_error(exc) == "NETWORK_CONNECT_TIMEOUT"
    assert classify_angel_error(str(exc)) == "NETWORK_CONNECT_TIMEOUT"
    assert not apply_shared_broker_cooldown(exc)
    assert not apply_shared_broker_cooldown(str(exc))
    assert totp not in sanitize_angel_error(exc)


def test_explicit_broker_http_status_still_triggers_rate_limit():
    from requests import Response
    from requests.exceptions import HTTPError
    r = Response()
    r.status_code = 429
    assert classify_angel_error(HTTPError("opaque", response=r)) == "BROKER_RATE_LIMIT_429"
    assert classify_angel_error("Handshake status 429") == "BROKER_RATE_LIMIT_429"
    assert classify_angel_error("429 Connection Limit Exceeded") == "BROKER_RATE_LIMIT_429"


def test_broker_429_preserves_shared_cooldown_and_sanitizes_logs():
    exc = RuntimeError("HTTP 429 Too Many Requests: connection limit exceeded X-PrivateKey=secret123 totp=999999")
    assert classify_angel_error(exc) == "BROKER_RATE_LIMIT_429"
    sanitized = sanitize_angel_error(exc)
    assert "BROKER_RATE_LIMIT_429" in sanitized
    assert "secret123" not in sanitized
    assert "999999" not in sanitized

    try:
        assert apply_shared_broker_cooldown(exc, seconds=15.0) is True
        assert shared_broker_cooldown_remaining() > 0.0
    finally:
        with common_ws._SHARED_BROKER_COOLDOWN_STATE_LOCK:
            common_ws._SHARED_BROKER_COOLDOWN_UNTIL = 0.0


def test_websocket_connect_sanitizes_last_error(monkeypatch):
    auth = _new_test_auth(clock=time.monotonic, is_market_open=True)

    def fail_auth(_max_age):
        raise RuntimeError("loginByPassword failed clientcode=SECRET_CLIENT password=SECRET_PW")

    auth.ensure_session_fresh = fail_auth
    ws = MarketDataWebSocket(auth=auth, auto_reconnect=False)
    with pytest.raises(TradingAppException) as exc_info:
        ws.connect(tokens=["99926000"], exchange_type=1, mode=3, reconnect_attempts=0)

    assert "SECRET_CLIENT" not in str(exc_info.value.message)
    assert "SECRET_PW" not in str(exc_info.value.message)
    assert "SECRET_CLIENT" not in (ws.health["last_error"] or "")
    assert "SECRET_PW" not in (ws.health["last_error"] or "")


def test_single_recovery_probe_and_group_isolation_on_outage(monkeypatch):
    monkeypatch.setattr(common_ws, "_SHARED_BROKER_MIN_CONNECT_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(common_ws, "_SHARED_BROKER_COOLDOWN_UNTIL", 0.0)
    monkeypatch.setattr(common_ws, "_SHARED_BROKER_LAST_CONNECT_STARTED_AT", 0.0)

    reg = InstrumentRegistry()
    nifty_spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "99926000"),
        symbol="NIFTY",
        underlying="NIFTY",
        instrument_type="index",
        exchange="NSE",
        segment="NSE",
        lot_size=1,
        tick_size=0.05,
    )
    banknifty_spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "99926009"),
        symbol="BANKNIFTY",
        underlying="BANKNIFTY",
        instrument_type="index",
        exchange="NSE",
        segment="NSE",
        lot_size=1,
        tick_size=0.05,
    )
    nifty_fut = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "58872"),
        symbol="NIFTYFUT",
        underlying="NIFTY",
        instrument_type="future",
        exchange="NFO",
        segment="NFO",
        lot_size=75,
        tick_size=0.05,
    )
    reg.register_many([nifty_spot, banknifty_spot, nifty_fut])

    connect_calls = []
    fail_connect = [True]

    class ProbeSocket:
        def __init__(self):
            self.connected = False
            self.connecting = False
            self.closed = False
            self.on_data = None
            self.on_error = None
            self.on_close = None
            self.on_open = None
            self.health = {"connected": False, "connecting": False, "stopping": False}

        def connect(self, tokens=None, exchange_type=None, groups=None, **kwargs):
            if groups is not None:
                connect_calls.append(sorted(groups.keys()))
            else:
                connect_calls.append([(exchange_type, tuple(tokens or ()))])
            if fail_connect[0]:
                raise TradingAppException("AngelAuthCircuitOpen", "Angel One authentication circuit open", 503)
            self.connected = True
            self.health["connected"] = True

        def close(self, timeout=2.0):
            self.connected = False
            self.closed = True
            self.health["connected"] = False

    manager = SharedIndexOnlyWebSocketManager(reg, socket_factory=ProbeSocket)
    monkeypatch.setattr(manager, "_ensure_recovery_supervisor", lambda: None)

    try:
        # Initial subscribe fails on first shard and breaks on AngelAuthCircuitOpen
        with pytest.raises(TradingAppException):
            manager.subscribe("shared-index-market-data:spot", [nifty_spot.key, banknifty_spot.key], mode=3)
        with pytest.raises(TradingAppException):
            manager.subscribe("shared-index-market-data:futures", [nifty_fut.key], mode=3)

        connect_calls.clear()
        # A shared auth cooldown defers all missing groups without creating
        # socket generations or counting a new failed connection.
        manager._group_reconnect.groups.clear()
        monkeypatch.setattr(manager, "_auth_connect_cooldown_remaining", lambda: 900.0)
        failures = manager._connect_failures
        manager._reconcile()
        assert not connect_calls
        assert manager._connect_failures == failures
        assert manager._auth_connect_deferred > 0
        monkeypatch.setattr(manager, "_auth_connect_cooldown_remaining", lambda: 0.0)
        # Simulate outage recovery pass while 0 sockets are connected & _connect_failures > 0:
        # Only ONE probe group should be attempted, not all 3!
        with pytest.raises(TradingAppException):
            manager._reconcile()
        assert len(connect_calls) == 1

        # Now connectivity recovers -> probe (3:0) succeeds, then 3:1 and 3:2 immediately connect!
        fail_connect[0] = False
        manager._group_reconnect.groups.clear()
        manager._reconcile()
        assert len(connect_calls) == 4  # 1 failed probe + 3 connected groups
        assert len(manager._sockets) == 3
        assert set(manager._sockets.keys()) == {
            SocketGroup(3, 0),
            SocketGroup(3, 1),
            SocketGroup(3, 2),
        }
    finally:
        manager.close()


def test_closed_network_cooldown_rebases_once_after_market_open_only():
    now = [1000.0]
    market_open = [False]
    auth = _new_test_auth(clock=lambda: now[0], is_market_open=False)
    auth._is_market_open_fn = lambda: market_open[0]
    auth._consecutive_failures = 6
    with auth._circuit_lock:
        auth._record_auth_failure_locked(ConnectTimeout("network timed out"))
    assert auth.connect_cooldown_remaining() == 1800
    now[0] += 60
    market_open[0] = True
    assert auth.connect_cooldown_remaining() == 30
    now[0] += 10
    assert auth.connect_cooldown_remaining() == 20
    now[0] += 20
    assert auth.circuit_snapshot()["state"] == "HALF_OPEN_READY"


def test_prior_429_circuit_cannot_extend_rate_limit_or_be_shortened(monkeypatch):
    now = [1000.0]
    market_open = [False]
    auth = _new_test_auth(clock=lambda: now[0], is_market_open=False)
    auth._is_market_open_fn = lambda: market_open[0]
    with auth._circuit_lock:
        auth._record_auth_failure_locked(RuntimeError("HTTP 429 too many requests"))
    market_open[0] = True
    assert auth.connect_cooldown_remaining() == 300
    monkeypatch.setattr(common_ws, "_SHARED_BROKER_COOLDOWN_UNTIL", 0.0)
    with pytest.raises(TradingAppException) as exc_info:
        auth.login()
    assert exc_info.value.name == "AngelAuthCircuitOpen"
    assert not apply_shared_broker_cooldown(exc_info.value)
    assert not apply_shared_broker_cooldown(str(exc_info.value))
    assert shared_broker_cooldown_remaining() == 0.0


def test_production_shared_factory_binds_exact_auth_cooldown(monkeypatch):
    import app.market_data.common_strategy_feed as shared
    now = [1000.0]
    auth = _new_test_auth(clock=lambda: now[0], is_market_open=False)
    with auth._circuit_lock:
        auth._record_auth_failure_locked(ConnectTimeout("network timed out"))
    # No socket or broker I/O: use an empty registry and inspect the actual
    # production manager factory wiring, not only a monkeypatched manager.
    monkeypatch.setattr(shared, "_SHARED_MANAGER", None)
    monkeypatch.setattr(shared, "_SHARED_AUTH", None)
    monkeypatch.setattr(shared, "_SHARED_MANAGER_CLOSING", False)
    manager = shared.shared_common_manager(auth=auth)
    try:
        assert manager._auth_connect_cooldown_remaining() == 300
        assert not manager._sockets
        now[0] += 300
        assert manager._auth_connect_cooldown_remaining() == 0
    finally:
        shared.close_shared_common_manager()
