import hashlib
import json
import math
import ssl
import sys
import time
import traceback
from threading import Event, Lock, Thread, current_thread
from typing import Any, Callable, Optional

import websocket as websocket_client
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

from app.algo.auth import AngelOneAuth, sanitize_angel_error
from app.core.config import settings
from app.core.exceptions import TradingAppException
from app.core.logger import app_logger


ANGEL_WS_PING_INTERVAL_SECONDS = 20
ANGEL_WS_PING_TIMEOUT_SECONDS = 10


def _log_transport_thread_stack(thread: Thread, *, phase: str) -> None:
    """Log the blocked transport thread's Python stack without dumping locals/payloads."""
    try:
        frame = sys._current_frames().get(thread.ident)
        if frame is None:
            app_logger.error(
                f"Angel WebSocket transport thread alive but no Python frame available phase={phase}",
            )
            return
        stack = "".join(traceback.format_stack(frame, limit=24))
        app_logger.error(
            f"Angel WebSocket transport thread stack phase={phase} "
            f"name={thread.name} ident={thread.ident}\\n{stack}"
        )
    except Exception as exc:
        app_logger.error(f"Unable to inspect Angel WebSocket transport thread phase={phase}: {exc}")




def _close_sdk_connection_bounded(socket: Any, *, phase: str, timeout_seconds: float = 1.0) -> bool:
    """Request SDK close off the transport callback and abort if SDK close stalls.

    SmartAPI's close_connection() is not guaranteed to return. In particular,
    calling it directly from on_open/on_data can block the run_forever thread
    itself, making the common-feed retirement gate wait forever. Keep the SDK
    call and any fallback bounded so callbacks and handshake admission unwind.
    """
    failure: dict[str, Exception] = {}
    # Capture the transport before SDK close starts: close_connection() may
    # clear wsapp.sock while its run_forever reader is still blocked.
    wsapp = getattr(socket, "wsapp", None)
    low_level_socket = getattr(wsapp, "sock", None) if wsapp is not None else None
    transport_thread = getattr(socket, "_transport_thread", None)

    def _close() -> None:
        try:
            socket.close_connection()
        except Exception as exc:
            failure["exception"] = exc

    worker = Thread(target=_close, name=f"angel-ws-sdk-close-{phase}", daemon=True)
    try:
        worker.start()
    except Exception as exc:
        # The SDK close worker never entered _close(). Fall back to the
        # retained low-level descriptor directly; do not execute the SDK's
        # potentially blocking close_connection() on this caller thread.
        app_logger.error(
            f"Unable to start Angel WebSocket SDK close worker phase={phase}: {exc}"
        )
        for method_name in ("abort", "shutdown"):
            method = getattr(low_level_socket, method_name, None)
            if callable(method):
                try:
                    method()
                except Exception as fallback_exc:
                    app_logger.warning(
                        f"Angel WebSocket low-level {method_name} fallback failed "
                        f"phase={phase}: {fallback_exc}"
                    )
            if transport_thread is not None and transport_thread is not current_thread():
                transport_thread.join(timeout=max(0.01, float(timeout_seconds)))
                if not transport_thread.is_alive():
                    break
        transport_alive = bool(transport_thread and transport_thread.is_alive())
        if transport_alive:
            _log_transport_thread_stack(transport_thread, phase=f"close-worker-start-failed-{phase}")
        return not transport_alive
    worker.join(timeout=max(0.01, float(timeout_seconds)))
    transport_alive = bool(transport_thread and transport_thread.is_alive())
    needs_abort = worker.is_alive() or transport_alive or "exception" in failure
    if needs_abort:
        abort = getattr(low_level_socket, "abort", None)
        if callable(abort):
            try:
                abort()
            except Exception as exc:
                app_logger.warning(f"Angel WebSocket low-level abort failed phase={phase}: {exc}")
        wait_seconds = max(0.01, float(timeout_seconds))
        if worker.is_alive():
            worker.join(timeout=wait_seconds)
        if transport_thread is not None and transport_thread is not current_thread() and transport_thread.is_alive():
            transport_thread.join(timeout=wait_seconds)
        # websocket-client abort() is conditional on its connected flag. During
        # close-handshake teardown it can be a no-op while recv_frame() remains
        # blocked. Escalate through WebSocket.shutdown(), which shuts down the
        # retained underlying descriptor and wakes the reader. The transport
        # thread is the authoritative reader-liveness signal even when the SDK
        # close worker returned successfully.
        if worker.is_alive() or (transport_thread is not None and transport_thread.is_alive()):
            shutdown = getattr(low_level_socket, "shutdown", None)
            if callable(shutdown):
                try:
                    shutdown()
                except Exception as exc:
                    app_logger.warning(
                        f"Angel WebSocket low-level shutdown failed phase={phase}: {exc}"
                    )
                if worker.is_alive():
                    worker.join(timeout=wait_seconds)
                if transport_thread is not None and transport_thread is not current_thread():
                    transport_thread.join(timeout=wait_seconds)
    if "exception" in failure:
        app_logger.warning(
            f"Angel WebSocket SDK close failed phase={phase}: {failure['exception']}"
        )
    if worker.is_alive():
        app_logger.error(
            f"Angel WebSocket SDK close worker still alive after bounded abort phase={phase}"
        )
        _log_transport_thread_stack(worker, phase=f"sdk-close-{phase}")
    transport_still_alive = bool(transport_thread and transport_thread.is_alive())
    if transport_still_alive:
        app_logger.error(
            f"Angel WebSocket transport thread still alive after bounded close phase={phase}"
        )
        _log_transport_thread_stack(transport_thread, phase=f"transport-close-{phase}")
    return not worker.is_alive() and not transport_still_alive


def _connect_sdk_socket_with_verified_tls(socket: Any) -> None:
    """Start the transport in a tracked thread and return after handshake outcome.

    The shared broker admission lock may cover this function, so it must return
    after open/error/timeout rather than after the long-lived run_forever loop.
    This serializes connection establishment while allowing healthy sockets to
    run independently once their handshake succeeds.
    """
    headers = {
        "Authorization": socket.auth_token,
        "x-api-key": socket.api_key,
        "x-client-code": socket.client_code,
        "x-feed-token": socket.feed_token,
    }
    ready = Event()
    outcome: dict[str, Any] = {}
    original_open = getattr(socket, "_on_open", None)
    original_error = getattr(socket, "_on_error", None)
    original_close = getattr(socket, "_on_close", None)
    original_data = getattr(socket, "_on_data", None)
    original_ping = getattr(socket, "_on_ping", None)
    original_pong = getattr(socket, "_on_pong", None)
    socket._heartbeat_lock = Lock()

    # Expose heartbeat observations separately from socket-open and market-data
    # delivery. A pong proves control-frame responsiveness, not subscription health.
    def observe_heartbeat(kind, original):
        def callback(wsapp, *details):
            with socket._heartbeat_lock:
                counter = f"_{kind}_count"
                timestamp = f"_last_{kind}_at_monotonic_ns"
                setattr(socket, counter, getattr(socket, counter, 0) + 1)
                setattr(socket, timestamp, time.monotonic_ns())
            if callable(original):
                return original(wsapp, *details)
            return None
        return callback

    socket._on_ping = observe_heartbeat("ping", original_ping)
    socket._on_pong = observe_heartbeat("pong", original_pong)

    # websocket-client invokes on_close(wsapp, close_status_code, close_msg),
    # while some SmartWebSocketV2 releases define _on_close(self, wsapp).
    # Adapt the callback at the boundary so a normal broker close cannot turn
    # into a TypeError and bypass the manager's single-owner recovery path.
    def on_close_compatible(wsapp, *close_details):
        if callable(original_close):
            return original_close(wsapp)
        return None

    def on_open_and_signal(wsapp):
        try:
            if callable(original_open):
                original_open(wsapp)
            outcome["opened"] = True
        finally:
            ready.set()

    def on_error_and_signal(wsapp, error):
        try:
            if callable(original_error):
                original_error(wsapp, error)
            outcome["error"] = str(error)
        finally:
            ready.set()

    def on_data_with_text_control_frames(wsapp, data, data_type, continue_flag):
        # websocket-client's on_data callback receives both text and binary
        # frames. SmartAPI 1.5.5 _on_data only forwards binary market ticks;
        # Angel's documented subscription rejection is JSON text, so without
        # this boundary adapter it is silently discarded.
        is_text = data_type == getattr(websocket_client.ABNF, "OPCODE_TEXT", 1) or isinstance(data, str)
        if is_text:
            try:
                decoded = data.decode("utf-8") if isinstance(data, (bytes, bytearray)) else data
                payload = json.loads(decoded)
            except (UnicodeDecodeError, TypeError, ValueError):
                return
            if isinstance(payload, dict) and (
                "errorCode" in payload or "errorMessage" in payload or "correlationID" in payload
            ):
                callback = getattr(socket, "on_control_message", None)
                if callable(callback):
                    callback(wsapp, payload)
            return
        if callable(original_data):
            original_data(wsapp, data, data_type, continue_flag)

    socket._on_open = on_open_and_signal
    socket._on_error = on_error_and_signal
    socket._on_data = on_data_with_text_control_frames
    socket.wsapp = websocket_client.WebSocketApp(
        socket.ROOT_URI,
        header=headers,
        on_open=socket._on_open,
        on_error=socket._on_error,
        on_close=on_close_compatible,
        on_data=socket._on_data,
        on_ping=socket._on_ping,
        on_pong=socket._on_pong,
    )

    def run_transport():
        try:
            socket.wsapp.run_forever(
                sslopt={"cert_reqs": ssl.CERT_REQUIRED},
                # VPS/network jitter can delay control-frame pong responses even
                # while market frames continue. Avoid recycling a healthy session
                # on a single 5-second heartbeat miss.
                ping_interval=ANGEL_WS_PING_INTERVAL_SECONDS,
                ping_timeout=ANGEL_WS_PING_TIMEOUT_SECONDS,
            )
        finally:
            if not ready.is_set():
                outcome["error"] = "transport exited before open"
                ready.set()

    worker = Thread(target=run_transport, name="angel-ws-transport", daemon=True)
    socket._transport_thread = worker
    try:
        worker.start()
    except Exception:
        # A failed start never enters run_transport/finally. Remove the
        # unstarted reference so close/reconnect diagnostics do not mistake it
        # for an owned transport worker or attempt to join it.
        if getattr(socket, "_transport_thread", None) is worker:
            socket._transport_thread = None
        raise
    timeout = max(1.0, float(getattr(socket, "_connect_handshake_timeout_seconds", 15.0)))
    if not ready.wait(timeout=timeout):
        _close_sdk_connection_bounded(socket, phase="handshake-timeout")
        raise TimeoutError(f"Angel WebSocket handshake timed out after {timeout:.1f}s")
    if not outcome.get("opened"):
        detail = outcome.get("error") or "transport exited before open"
        raise ConnectionError(f"Angel WebSocket failed before open: {detail}")



class MarketDataWebSocket:
    """Resilient Angel One SmartAPI WebSocket V2 client."""

    def __init__(self, auth: Optional[AngelOneAuth] = None, auto_reconnect: bool = True):
        self.auth = auth or AngelOneAuth()
        self.websocket = None
        self.exchange_type: Optional[int] = None
        self.mode: int = 1
        self.correlation_id: str = "market-data"
        self._wire_correlation_id: str = hashlib.sha256(b"market-data").hexdigest()[:10]
        self.tokens: list[str] = []
        self.subscriptions: dict[int, list[str]] = {}
        self.on_data: Optional[Callable] = None
        self.on_failure: Optional[Callable[[str], None]] = None
        self.on_lifecycle: Optional[Callable[[str, int], None]] = None
        self.on_control_message: Optional[Callable[[dict[str, Any]], None]] = None
        self._lock = Lock()
        self._connected = False
        self._stopping = False
        self._reconnect_attempts = 3
        self._reconnect_delay_seconds = 2.0
        self._reconnect_thread = None
        self._is_reconnecting = False
        self._consecutive_failures = 0
        self._error_count = 0
        self._reconnect_count = 0
        self._last_error = None
        self._reconnect_lock = Lock()
        self._subscribe_send_lock = Lock()
        # Invalidates reconnect workers that were queued before close().
        self._lifecycle_generation = 0
        self._auto_reconnect = bool(auto_reconnect)
        # SDK subscribe calls can exceed a quarter-second under ordinary jitter.
        # Keep a bounded failure path without invalidating healthy sockets too eagerly.
        self._socket_operation_timeout_seconds = 5.0
        self._connecting = False
        self._transport_thread: Thread | None = None
        self._transport_close_timed_out = False
        self._initial_subscribe_success: bool | None = None
        # A successful SDK send is not a broker acknowledgement. Keep the
        # broker response state explicit and fail closed until data or a
        # documented rejection frame is observed.
        self._subscription_response_state = "NOT_SENT"
        self._subscription_rejection_count = 0
        self._last_subscription_response: dict[str, Any] | None = None

    @property
    def health(self) -> dict:
        with self._lock:
            transport_thread = self._transport_thread
            return {
                "connected": self._connected,
                "connecting": self._connecting,
                "stopping": self._stopping,
                "error_count": self._error_count,
                "reconnect_count": self._reconnect_count,
                "consecutive_failures": self._consecutive_failures,
                "last_error": self._last_error,
                "transport_thread_alive": bool(transport_thread and transport_thread.is_alive()),
                "transport_close_timed_out": self._transport_close_timed_out,
                "initial_subscribe_success": self._initial_subscribe_success,
                "initial_subscribe_send_success": self._initial_subscribe_success,
                "subscription_response_state": self._subscription_response_state,
                "subscription_rejection_count": self._subscription_rejection_count,
                "last_subscription_response": dict(self._last_subscription_response) if self._last_subscription_response else None,
                "ping_count": getattr(self.websocket, "_ping_count", 0) if self.websocket is not None else 0,
                "pong_count": getattr(self.websocket, "_pong_count", 0) if self.websocket is not None else 0,
                "last_ping_at_monotonic_ns": getattr(self.websocket, "_last_ping_at_monotonic_ns", None) if self.websocket is not None else None,
                "last_pong_at_monotonic_ns": getattr(self.websocket, "_last_pong_at_monotonic_ns", None) if self.websocket is not None else None,
                "ping_interval_seconds": ANGEL_WS_PING_INTERVAL_SECONDS,
                "ping_timeout_seconds": ANGEL_WS_PING_TIMEOUT_SECONDS,
                **self._heartbeat_health_snapshot_locked(),
            }

    def _heartbeat_health_snapshot_locked(self) -> dict[str, Any]:
        """Return diagnostic heartbeat state without treating it as feed readiness."""
        socket = self.websocket
        if socket is None:
            return {"heartbeat_state": "NO_SOCKET", "last_pong_age_seconds": None}
        lock = getattr(socket, "_heartbeat_lock", None)
        if lock is None:
            return {"heartbeat_state": "UNOBSERVED", "last_pong_age_seconds": None}
        with lock:
            last_pong = getattr(socket, "_last_pong_at_monotonic_ns", None)
            # Keep frame counters and timestamps from one callback-consistent
            # snapshot; on_ping/on_pong update these fields under this lock.
            server_ping_count = int(getattr(socket, "_ping_count", 0) or 0)
            pong_count = int(getattr(socket, "_pong_count", 0) or 0)
        now_ns = time.monotonic_ns()
        pong_age = max(0.0, (now_ns - last_pong) / 1_000_000_000) if last_pong else None
        # websocket-client's on_ping callback observes a Ping received FROM
        # the peer; run_forever() sends its own Ping internally. These callbacks
        # therefore cannot establish the client Ping send time or correlate a
        # Pong to a particular Ping. Do not infer timeout/staleness from them.
        if server_ping_count and pong_count:
            state = "BIDIRECTIONAL_CONTROL_FRAMES_OBSERVED"
        elif server_ping_count:
            state = "SERVER_PING_OBSERVED"
        elif pong_count:
            state = "PONG_FRAME_OBSERVED_PING_SEND_UNOBSERVED"
        else:
            state = "NO_HEARTBEAT_FRAMES_OBSERVED"
        return {
            "heartbeat_state": state,
            "last_pong_age_seconds": pong_age,
            "server_ping_count": server_ping_count,
            "pong_count": pong_count,
            "client_ping_send_observed": False,
            "ping_timeout_verifiable": False,
        }

    @property
    def connecting(self) -> bool:
        with self._lock:
            return self._connecting

    @property
    def connected(self) -> bool:
        with self._lock:
            return self._connected

    def mark_session_stale(self) -> None:
        """Defer a forced fresh login until the next admitted handshake."""
        marker = getattr(self.auth, "mark_session_stale", None)
        if callable(marker):
            marker()

    def _token_groups(self) -> list[dict]:
        return [{"exchangeType": exchange_type, "tokens": list(tokens)} for exchange_type, tokens in sorted(self.subscriptions.items()) if tokens]

    def _set_subscriptions(self, subscriptions: dict[int, list[str]]) -> None:
        normalized: dict[int, list[str]] = {}
        for exchange_type, tokens in subscriptions.items():
            if not isinstance(exchange_type, int) or isinstance(exchange_type, bool) or exchange_type <= 0:
                raise ValueError("subscription exchange_type must be a positive integer")
            values = [str(token).strip() for token in tokens if str(token).strip()]
            if values:
                normalized[exchange_type] = list(dict.fromkeys(values))
        if not normalized:
            raise ValueError("at least one WebSocket subscription is required")
        self.subscriptions = normalized
        self.exchange_type = next(iter(normalized))
        self.tokens = list(normalized[self.exchange_type])

    def _build_socket(self):
        # A VPS process can outlive the Angel session. Refresh before every
        # socket creation so reconnects never reuse an expired JWT/feed token.
        self.auth.ensure_session_fresh(settings.ANGEL_SESSION_REFRESH_INTERVAL_SECONDS)
        session_data = self.auth.session_data or {}
        auth_token = session_data.get("jwtToken")
        feed_token = session_data.get("feedToken")
        if not auth_token or not feed_token:
            raise TradingAppException("WebSocketAuthError", "JWT token or feed token is missing.", 401)
        socket = SmartWebSocketV2(auth_token, self.auth.api_key, self.auth.client_id, feed_token)

        # SmartWebSocketV2's built-in _on_error() closes and reconnects the
        # same SDK instance. Its on_close callback then triggers our common
        # manager to replace that socket concurrently, creating overlapping
        # sessions and repeated disconnect/reconnect loops. The application
        # already owns recovery, so forward the original SDK error directly
        # and let exactly one recovery owner replace the socket.
        def forward_sdk_error(wsapp, error):
            callback = getattr(socket, "on_error", None)
            if callable(callback):
                callback(wsapp, error)

        socket._on_error = forward_sdk_error
        # The shared manager owns retries; disable SmartAPI's nested retry loop.
        socket.MAX_RETRY_ATTEMPT = 0

        # Override only the real Angel SDK transport. Test doubles and alternate
        # socket adapters keep their own connect() implementation.
        if all(hasattr(socket, attr) for attr in (
            "ROOT_URI", "auth_token", "api_key", "client_code", "feed_token",
            "_on_open", "_on_close", "_on_data", "_on_ping", "_on_pong",
        )):
            socket.connect = lambda: _connect_sdk_socket_with_verified_tls(socket)

        def emit_lifecycle(event: str) -> None:
            callback = self.on_lifecycle
            if callback is not None:
                try:
                    callback(event, time.monotonic_ns())
                except Exception as exc:
                    app_logger.error(f"Angel One lifecycle observer failed: {type(exc).__name__}: {exc}")

        def handle_open(wsapp):
            with self._lock:
                if self._stopping or self.websocket is not socket:
                    return
                self._connected = True
                self._connecting = False
                self._initial_subscribe_success = None
                self._subscription_response_state = "PENDING"
                self._last_subscription_response = None
                self._consecutive_failures = 0
                self._last_error = None
                initial_payload = (
                    self._token_groups()
                    if self.exchange_type is not None and self.tokens
                    else []
                )
            app_logger.info("Angel One WebSocket connected")
            emit_lifecycle("OPEN")
            if initial_payload:
                self._subscribe_initial_bounded(socket, initial_payload)

        # The SDK can emit on_error followed by on_close for one disconnect.
        # Notify the shared manager only once, so it requests one recovery.
        failure_notification_lock = Lock()
        failure_notification_sent = False

        def notify_failure_once(reason: str) -> bool:
            nonlocal failure_notification_sent
            with failure_notification_lock:
                if failure_notification_sent:
                    return False
                failure_notification_sent = True
            with self._lock:
                failure_callback = self.on_failure
            if failure_callback is not None:
                try:
                    failure_callback(reason)
                except Exception as exc:
                    app_logger.error(f"Angel One WebSocket failure notification failed: {exc}")
            return True

        def handle_data(wsapp, message):
            with self._lock:
                current = not self._stopping and self.websocket is socket
                callback = self.on_data if current else None
                if current and isinstance(message, dict):
                    token = str(message.get("token", "")).strip()
                    exchange_type = message.get("exchange_type")
                    expected = self.subscriptions.get(exchange_type, [])
                    if token and token in expected and self._subscription_response_state in {"PENDING", "SENT_UNCONFIRMED"}:
                        self._subscription_response_state = "DATA_SEEN"
            if callback is not None:
                callback(message)

        def handle_control_message(wsapp, message):
            # Angel documents JSON text frames for subscription errors with
            # correlationID/errorCode/errorMessage. Do not interpret a generic
            # control frame or socket-open event as authentication success.
            safe = {
                key: str(message[key])[:256]
                for key in ("correlationID", "errorCode", "errorMessage")
                if key in message and message[key] is not None
            }
            with self._lock:
                if self._stopping or self.websocket is not socket:
                    return
                self._last_subscription_response = safe
                if "errorCode" in safe or "errorMessage" in safe:
                    self._subscription_response_state = "REJECTED"
                    self._subscription_rejection_count += 1
                callback = self.on_control_message
            app_logger.warning(
                "Angel One WebSocket broker control response "
                f"state={self._subscription_response_state} "
                f"correlation_id={safe.get('correlationID', 'unknown')} "
                f"error_code={safe.get('errorCode', 'none')}"
            )
            if callback is not None:
                try:
                    callback(dict(safe))
                except Exception as exc:
                    app_logger.error(f"Angel WebSocket control observer failed: {type(exc).__name__}: {exc}")

        def handle_error(wsapp, error):
            with self._lock:
                if self._stopping or self.websocket is not socket:
                    return
                self._connected = False
                self._connecting = False
                self._error_count += 1
                self._consecutive_failures += 1
                error_detail = (
                    f"{type(error).__name__}: {error}"
                    if isinstance(error, BaseException)
                    else str(error)
                )
                self._last_error = error_detail
                failure_callback = self.on_failure
            app_logger.error(f"Angel One WebSocket error: {error_detail}")
            emit_lifecycle("ERROR")
            first_failure = notify_failure_once(error_detail)
            if first_failure and self._auto_reconnect:
                self._schedule_reconnect()

        def handle_close(wsapp):
            with self._lock:
                current = self.websocket is socket
                if current:
                    self._connected = False
                    self._connecting = False
                stopping = self._stopping or not current
            close_code = getattr(wsapp, "close_status_code", None)
            close_reason = getattr(wsapp, "close_reason", None)
            app_logger.warning(
                f"Angel One WebSocket connection closed code={close_code} reason={close_reason}"
            )
            emit_lifecycle("CLOSED")
            first_failure = False
            if not stopping:
                first_failure = notify_failure_once("socket closed")
            if first_failure and self._auto_reconnect:
                self._schedule_reconnect()

        socket.on_open = handle_open
        socket.on_data = handle_data
        socket.on_control_message = handle_control_message
        socket.on_error = handle_error
        socket.on_close = handle_close
        return socket

    def _subscribe_initial_bounded(self, socket: Any, initial_payload: list[dict] | None = None) -> None:
        """Bound the local SDK send; this is not broker-side acceptance."""
        completed = Event()
        failure: dict[str, Exception] = {}
        if initial_payload is None:
            with self._lock:
                payload = self._token_groups()
                correlation_id = self._wire_correlation_id
                mode = self.mode
        else:
            payload = initial_payload
            with self._lock:
                correlation_id = self._wire_correlation_id
                mode = self.mode

        def _subscribe() -> None:
            acquired = self._subscribe_send_lock.acquire(
                timeout=max(0.01, self._socket_operation_timeout_seconds)
            )
            if not acquired:
                failure["exception"] = TimeoutError("subscribe send lock timed out")
                completed.set()
                return
            try:
                socket.subscribe(correlation_id, mode, payload)
            except Exception as exc:
                failure["exception"] = exc
            finally:
                self._subscribe_send_lock.release()
                completed.set()

        subscribe_worker = Thread(
            target=_subscribe,
            name="angel-ws-initial-subscribe",
            daemon=True,
        )
        try:
            subscribe_worker.start()
        except Exception as exc:
            # The SDK send body never ran, so route startup failure through
            # the same fail-closed subscription recovery path as send errors.
            failure["exception"] = exc
            completed.set()
        finished = completed.wait(timeout=max(0.01, self._socket_operation_timeout_seconds))
        error = failure.get("exception")
        if finished and error is None:
            with self._lock:
                self._initial_subscribe_success = True
                if self._subscription_response_state == "PENDING":
                    self._subscription_response_state = "SENT_UNCONFIRMED"
            return
        with self._lock:
            self._initial_subscribe_success = False
            self._subscription_response_state = "SEND_FAILED"
        if not finished:
            reason = f"initial subscribe exceeded {self._socket_operation_timeout_seconds:.2f}s"
        else:
            reason = f"initial subscribe failed: {type(error).__name__}: {error}"
        app_logger.error(f"Angel One WebSocket {reason}")
        with self._lock:
            self._connected = False
            self._last_error = reason
            self._consecutive_failures += 1
            failure_callback = self.on_failure
        if failure_callback is not None:
            try:
                failure_callback(reason)
            except Exception as exc:
                app_logger.error(f"Angel One WebSocket initial-subscribe notification failed: {exc}")
        # The failed subscribe cannot be trusted, even when a recovery callback
        # exists. Close this transport now; the common manager (auto-reconnect
        # disabled) or this wrapper (auto-reconnect enabled) owns replacement.
        _close_sdk_connection_bounded(socket, phase="initial-subscribe-failure")
        if self._auto_reconnect:
            self._schedule_reconnect()

    def _schedule_reconnect(self) -> None:
        with self._reconnect_lock:
            if self._stopping:
                return
            if self._is_reconnecting:
                return
            self._is_reconnecting = True
            worker = Thread(
                target=self._reconnect_after_disconnect,
                name="angel-ws-reconnect",
                daemon=True,
            )
            self._reconnect_thread = worker
            self._reconnect_count += 1
            try:
                worker.start()
            except Exception as exc:
                self._reconnect_thread = None
                self._is_reconnecting = False
                self._reconnect_count -= 1
                app_logger.error(f"Unable to start Angel WebSocket reconnect worker: {exc}")

    def _reconnect_after_disconnect(self) -> None:
        retry_after_exit = False
        with self._lock:
            exchange_type = self.exchange_type
            tokens = list(self.tokens)
            mode = self.mode
            correlation_id = self.correlation_id
            on_data = self.on_data
            on_failure = self.on_failure
        try:
            # Keep cleanup in the finally path even when a caller has no
            # remaining subscriptions; otherwise this client stays permanently
            # marked as reconnecting and future recovery signals are ignored.
            if exchange_type is None or not tokens:
                return
            with self._lock:
                reconnect_generation = self._lifecycle_generation
                if self._stopping:
                    return
            reconnect_subscriptions = dict(self.subscriptions) or {exchange_type: tokens}
            self.connect(
                subscriptions=reconnect_subscriptions,
                _expected_lifecycle_generation=reconnect_generation,
                mode=mode,
                correlation_id=correlation_id,
                on_data=on_data,
                on_failure=on_failure,
                reconnect_attempts=self._reconnect_attempts,
                reconnect_delay_seconds=self._reconnect_delay_seconds,
            )
        except Exception as exc:
            with self._lock:
                self._error_count += 1
                self._consecutive_failures += 1
                self._last_error = str(exc)
                stopping = self._stopping
                failures = self._consecutive_failures
            app_logger.error(f"Angel One WebSocket reconnect failed: {exc}")
            if not stopping:
                delay = min(60.0, self._reconnect_delay_seconds * (2 ** min(failures - 1, 5)))
                time.sleep(delay)
                retry_after_exit = True
        finally:
            with self._reconnect_lock:
                if self._reconnect_thread is current_thread():
                    self._reconnect_thread = None
                self._is_reconnecting = False
                should_retry = retry_after_exit and not self._stopping
            if should_retry:
                self._schedule_reconnect()

    def connect(self, exchange_type: int | None = None, tokens: list[str] | None = None, mode: int = 1, correlation_id: str = "market-data", on_data: Optional[Callable] = None, reconnect_attempts: int = 3, reconnect_delay_seconds: float = 2.0, subscriptions: Optional[dict[int, list[str]]] = None, on_failure: Optional[Callable[[str], None]] = None, on_lifecycle: Optional[Callable[[str, int], None]] = None, on_control_message: Optional[Callable[[dict[str, Any]], None]] = None, _expected_lifecycle_generation: int | None = None):
        """Connect and retry failed starts while preserving validated subscriptions."""
        if exchange_type is not None and (not isinstance(exchange_type, int) or isinstance(exchange_type, bool) or exchange_type <= 0):
            raise ValueError("exchange_type must be a positive integer")
        if not isinstance(mode, int) or isinstance(mode, bool) or mode not in {1, 2, 3, 4}:
            raise ValueError("mode must be one of 1, 2, 3 or 4")
        if not isinstance(reconnect_attempts, int) or isinstance(reconnect_attempts, bool) or reconnect_attempts < 0:
            raise ValueError("reconnect_attempts must be a non-negative integer")
        if not math.isfinite(float(reconnect_delay_seconds)) or reconnect_delay_seconds < 0:
            raise ValueError("reconnect_delay_seconds must be finite and non-negative")
        if not str(correlation_id).strip():
            raise ValueError("correlation_id is required")
        if subscriptions is None:
            if exchange_type is None or tokens is None:
                raise ValueError("exchange_type and tokens are required when subscriptions is omitted")
            subscriptions = {exchange_type: tokens}
        elif exchange_type is not None or tokens is not None:
            raise ValueError("use either subscriptions or exchange_type/tokens, not both")
        if on_data is not None and not callable(on_data):
            raise ValueError("on_data must be callable")
        if on_lifecycle is not None and not callable(on_lifecycle):
            raise ValueError("on_lifecycle must be callable")
        if on_control_message is not None and not callable(on_control_message):
            raise ValueError("on_control_message must be callable")
        with self._lock:
            if _expected_lifecycle_generation is not None and (
                self._stopping or self._lifecycle_generation != _expected_lifecycle_generation
            ):
                return
            self._set_subscriptions(subscriptions)
            self.mode = mode
            self.correlation_id = correlation_id.strip()
            # Angel documents a maximum of 10 alphanumeric characters.
            # Keep the caller label for diagnostics, but send a deterministic
            # broker-safe ID so existing descriptive IDs remain compatible.
            self._wire_correlation_id = hashlib.sha256(self.correlation_id.encode("utf-8")).hexdigest()[:10]
            self.on_data = on_data
            self.on_failure = on_failure
            self.on_lifecycle = on_lifecycle
            if on_control_message is not None:
                self.on_control_message = on_control_message
            # Only an explicit caller may reopen a stopped wrapper. Internal
            # reconnect workers must match the lifecycle generation they captured.
            if _expected_lifecycle_generation is None:
                # An explicit new lifecycle supersedes any older reconnect worker.
                self._lifecycle_generation += 1
                self._stopping = False
            self._connecting = True
            self._reconnect_attempts = reconnect_attempts
            self._reconnect_delay_seconds = reconnect_delay_seconds
        last_error = None
        for attempt in range(reconnect_attempts + 1):
            with self._lock:
                if self._stopping or (
                    _expected_lifecycle_generation is not None
                    and self._lifecycle_generation != _expected_lifecycle_generation
                ):
                    return
            sdk_socket = None
            try:
                sdk_socket = self._build_socket()
                with self._lock:
                    # close() or a newer connect() may have superseded this
                    # attempt while authentication/socket construction ran.
                    if self._stopping or (
                        _expected_lifecycle_generation is not None
                        and self._lifecycle_generation != _expected_lifecycle_generation
                    ):
                        # Authentication may complete after a newer lifecycle
                        # has replaced this reconnect attempt. Never publish
                        # its socket as the current transport.
                        return
                    self.websocket = sdk_socket
                    self._transport_thread = None
                    self._transport_close_timed_out = False
                sdk_socket.connect()
                # Never let a late connect completion publish thread/state for
                # a socket that close() or a replacement attempt has retired.
                with self._lock:
                    stale_attempt = self._stopping or self.websocket is not sdk_socket or (
                        _expected_lifecycle_generation is not None
                        and self._lifecycle_generation != _expected_lifecycle_generation
                    )
                    if not stale_attempt:
                        self._transport_thread = getattr(sdk_socket, "_transport_thread", None)
                        # on_open may report initial-subscription failure before connect returns.
                        if self._connected and self._last_error is None:
                            self._consecutive_failures = 0
                if stale_attempt:
                    _close_sdk_connection_bounded(
                        sdk_socket, phase=f"superseded-connect-attempt-{attempt + 1}"
                    )
                    return
                return
            except Exception as exc:
                last_error = exc
                transport_thread = getattr(sdk_socket, "_transport_thread", None) if sdk_socket else None
                with self._lock:
                    stale_attempt = self._stopping or (
                        sdk_socket is not None and self.websocket is not sdk_socket
                    ) or (
                        _expected_lifecycle_generation is not None
                        and self._lifecycle_generation != _expected_lifecycle_generation
                    )
                    if not stale_attempt:
                        self._transport_thread = transport_thread
                        self._connected = False
                        self._connecting = False
                        self._error_count += 1
                        self._consecutive_failures += 1
                        self._last_error = sanitize_angel_error(exc)
                if stale_attempt:
                    if sdk_socket is not None:
                        _close_sdk_connection_bounded(
                            sdk_socket, phase=f"stale-connect-failure-{attempt + 1}"
                        )
                    return
                # Failed handshakes can leave run_forever unwinding after connect()
                # raises. Request SDK close and wait boundedly before another attempt.
                if sdk_socket is not None:
                    _close_sdk_connection_bounded(
                        sdk_socket, phase=f"connect-attempt-{attempt + 1}-failure"
                    )
                if transport_thread is not None and transport_thread is not current_thread():
                    transport_thread.join(timeout=1.0)
                # _close_sdk_connection_bounded() already captured the low-level
                # descriptor before SDK teardown and applied abort -> shutdown.
                # Do not re-read wsapp.sock here: SmartAPI may have cleared it,
                # making a second abort ineffective and obscuring the real
                # transport-retirement result. If the tracked thread remains
                # alive, quarantine this attempt below and never overlap sockets.
                if transport_thread is not None and transport_thread.is_alive():
                    with self._lock:
                        self._transport_close_timed_out = True
                    app_logger.error(
                        f"Angel WebSocket transport still alive after failed handshake cleanup; "
                        f"attempt={attempt + 1}"
                    )
                    _log_transport_thread_stack(
                        transport_thread,
                        phase="handshake-failure-after-abort",
                    )
                    # Do not create another socket while the previous transport
                    # may still own a broker session.
                    break
                app_logger.error(f"WebSocket connection attempt {attempt + 1} failed: {sanitize_angel_error(exc)}")
                if attempt < reconnect_attempts:
                    time.sleep(reconnect_delay_seconds * (attempt + 1))
        if isinstance(last_error, TradingAppException):
            raise last_error
        raise TradingAppException("WebSocketConnectionError", sanitize_angel_error(last_error), 502)

    def subscribe_groups(self, groups: dict[int, list[str]], mode: Optional[int] = None) -> None:
        """Add exchange/token groups to the shared Angel session."""
        normalized: dict[int, list[str]] = {}
        for exchange_type, tokens in groups.items():
            if not isinstance(exchange_type, int) or isinstance(exchange_type, bool) or exchange_type <= 0:
                raise ValueError("exchange_type must be a positive integer")
            values = [str(token).strip() for token in tokens if str(token).strip()]
            if values:
                normalized[exchange_type] = list(dict.fromkeys(values))
        if not normalized:
            return
        with self._lock:
            added_groups: dict[int, list[str]] = {}
            for exchange_type, tokens in normalized.items():
                current = self.subscriptions.setdefault(exchange_type, [])
                existing = set(current)
                added = [token for token in tokens if token not in existing]
                if added:
                    added_groups[exchange_type] = added
                    self.subscriptions[exchange_type] = current + added
            self.exchange_type = next(iter(self.subscriptions))
            self.tokens = list(self.subscriptions[self.exchange_type])
            previous_mode = self.mode
            mode_changed = mode is not None and mode != previous_mode
            if mode is not None:
                self.mode = mode
            socket = self.websocket
            connected = self._connected
            correlation_id = self._wire_correlation_id
            current_mode = self.mode
            if mode_changed:
                payload = self._token_groups()
            elif added_groups:
                payload = [
                    {"exchangeType": exchange_type, "tokens": tokens}
                    for exchange_type, tokens in sorted(added_groups.items())
                ]
            else:
                payload = []
        if socket and connected and payload:
            with self._subscribe_send_lock:
                socket.subscribe(correlation_id, current_mode, payload)

    def unsubscribe_groups(self, groups: dict[int, list[str]]) -> None:
        """Remove exchange/token groups from the shared Angel session."""
        normalized: dict[int, list[str]] = {}
        for exchange_type, tokens in groups.items():
            values = [str(token).strip() for token in tokens if str(token).strip()]
            if values:
                normalized[exchange_type] = list(dict.fromkeys(values))
        if not normalized:
            return
        with self._lock:
            for exchange_type, tokens in normalized.items():
                current = self.subscriptions.get(exchange_type, [])
                remaining = [token for token in current if token not in set(tokens)]
                if remaining:
                    self.subscriptions[exchange_type] = remaining
                else:
                    self.subscriptions.pop(exchange_type, None)
            if self.subscriptions:
                self.exchange_type = next(iter(self.subscriptions))
                self.tokens = list(self.subscriptions[self.exchange_type])
            else:
                self.exchange_type = None
                self.tokens = []
            socket = self.websocket
            connected = self._connected
            correlation_id = self._wire_correlation_id
            current_mode = self.mode
        if socket and connected:
            socket.unsubscribe(correlation_id, current_mode, [{"exchangeType": e, "tokens": t} for e, t in normalized.items()])

    def subscribe(self, tokens: list[str], mode: Optional[int] = None):
        """Replace the remembered token set and subscribe when connected."""
        normalized = [str(token).strip() for token in tokens if str(token).strip()]
        if not normalized:
            raise ValueError("at least one WebSocket token is required")
        if mode is not None and (not isinstance(mode, int) or isinstance(mode, bool) or mode not in {1, 2, 3, 4}):
            raise ValueError("mode must be one of 1, 2, 3 or 4")
        with self._lock:
            self.tokens = list(dict.fromkeys(normalized))
            exchange_type = self.exchange_type
            if exchange_type is None:
                raise ValueError("exchange_type is not configured")
            self.subscriptions[exchange_type] = list(self.tokens)
            if mode is not None:
                self.mode = mode
            socket = self.websocket
            exchange_type = self.exchange_type
            connected = self._connected
            correlation_id = self._wire_correlation_id
            current_mode = self.mode
            payload = self._token_groups()
        if socket and connected and exchange_type is not None:
            socket.subscribe(correlation_id, current_mode, payload)

    def unsubscribe(self, tokens: list[str]):
        """Unsubscribe tokens and remove them from the remembered set."""
        normalized = [str(token).strip() for token in tokens if str(token).strip()]
        if not normalized:
            return
        with self._lock:
            normalized_set = set(normalized)
            self.tokens = [token for token in self.tokens if token not in normalized_set]
            if self.exchange_type is not None:
                if self.tokens:
                    self.subscriptions[self.exchange_type] = list(self.tokens)
                else:
                    self.subscriptions.pop(self.exchange_type, None)
            socket = self.websocket
            exchange_type = self.exchange_type
            connected = self._connected
            correlation_id = self._wire_correlation_id
            current_mode = self.mode
        if socket and connected and exchange_type is not None:
            socket.unsubscribe(correlation_id, current_mode, [{"exchangeType": exchange_type, "tokens": normalized}])

    def close(self):
        """Stop reconnects, close the SDK socket, and verify transport termination."""
        with self._lock:
            self._stopping = True
            self._lifecycle_generation += 1
            self._connected = False
            self._connecting = False
            socket = self.websocket
            self.websocket = None
            # Retain the low-level socket before close_connection()/teardown can
            # clear wsapp.sock while the transport thread is still unwinding.
            wsapp = getattr(socket, "wsapp", None) if socket is not None else None
            low_level_socket = getattr(wsapp, "sock", None) if wsapp is not None else None
            # connect() may still be waiting for the SDK handshake and therefore
            # has not copied the SDK's transport thread onto this wrapper yet.
            # Read the SDK-owned thread directly so close can retire it now.
            transport_thread = self._transport_thread or getattr(socket, "_transport_thread", None)
            if transport_thread is not None:
                self._transport_thread = transport_thread
        close_error = None
        close_worker = None
        if socket:
            # SmartWebSocketV2.close_connection() calls into websocket-client
            # synchronously and can itself block before we reach the transport
            # join/abort below. Run it separately so the close deadline actually
            # bounds this call as well as run_forever's shutdown.
            def close_sdk_connection():
                nonlocal close_error
                try:
                    socket.close_connection()
                except Exception as exc:
                    close_error = exc

            close_worker = Thread(
                target=close_sdk_connection,
                name="angel-ws-close-call",
                daemon=True,
            )
            close_worker.start()
            close_worker.join(timeout=1.0)
            if close_worker.is_alive():
                app_logger.error(
                    "Angel WebSocket SDK close_connection() exceeded 1s; "
                    "continuing with bounded transport shutdown"
                )
                _log_transport_thread_stack(close_worker, phase="sdk-close-call-timeout")
        # close_connection can return while run_forever is still unwinding, or
        # remain blocked in SDK code. Give the transport a short graceful window,
        # then abort the underlying TCP socket. This is especially important when
        # close races with connect(): retirement must not wait forever while the
        # manager holds broker admission.
        if (
            transport_thread is not None
            and transport_thread is not current_thread()
            and transport_thread.is_alive()
        ):
            transport_thread.join(timeout=1.0)
        if (
            transport_thread is not None
            and transport_thread is not current_thread()
            and transport_thread.is_alive()
        ):
            abort = getattr(low_level_socket, "abort", None)
            abort_attempted = callable(abort)
            if abort_attempted:
                try:
                    abort()
                except Exception as abort_exc:
                    app_logger.error(f"Angel WebSocket transport abort failed during close: {abort_exc}")
                # Allow the abort to wake the reader before escalating to shutdown.
                transport_thread.join(timeout=1.0)
            # websocket-client abort() is conditional on its connected flag.
            # During a close-handshake wait, connected may already be False, so
            # abort can be a no-op while recv_frame() remains blocked. If the
            # transport is still alive, shut down the retained descriptor.
            if transport_thread.is_alive():
                shutdown = getattr(low_level_socket, "shutdown", None)
                if callable(shutdown):
                    try:
                        shutdown()
                        app_logger.warning(
                            "Angel WebSocket transport required immediate descriptor shutdown "
                            "after abort did not terminate the close-handshake reader"
                        )
                    except Exception as shutdown_exc:
                        app_logger.error(
                            f"Angel WebSocket transport shutdown failed during close: {shutdown_exc}"
                        )
                    transport_thread.join(timeout=6.0)
                elif abort_attempted:
                    # Preserve the existing bounded wait when this wrapper has
                    # abort() but exposes no separate shutdown() method.
                    transport_thread.join(timeout=6.0)
        # A timed-out SDK close call may unwind after the transport is aborted.
        # Do not let that helper hold the common-feed retirement worker forever.
        if close_worker is not None and close_worker.is_alive():
            close_worker.join(timeout=1.0)
            if close_worker.is_alive():
                _log_transport_thread_stack(close_worker, phase="sdk-close-call-after-abort")
        still_alive = bool(transport_thread and transport_thread.is_alive())
        with self._lock:
            self._transport_close_timed_out = still_alive
            if not still_alive:
                self._transport_thread = None
        if still_alive:
            app_logger.error(
                "Angel WebSocket transport did not terminate within close timeout; "
                "possible orphan broker session"
            )
            _log_transport_thread_stack(transport_thread, phase="graceful-close-timeout")
        if close_error is not None:
            raise close_error
        app_logger.info(f"Angel One WebSocket closed transport_alive={still_alive}")


# Install the existing abort fallback only when broker transport is imported.
def _install_transport_abort_fallback() -> None:
    from threading import current_thread

    from app.core.logger import app_logger

    original_close = MarketDataWebSocket.close
    if getattr(MarketDataWebSocket, "_transport_abort_fallback_installed", False):
        return

    def close_with_transport_abort(self):
        with self._lock:
            sdk_socket = self.websocket
            transport_thread = self._transport_thread
            wsapp = getattr(sdk_socket, "wsapp", None) if sdk_socket is not None else None
            low_level_socket = getattr(wsapp, "sock", None) if wsapp is not None else None
            abort = getattr(low_level_socket, "abort", None)

        original_close(self)

        if (
            transport_thread is None
            or transport_thread is current_thread()
            or not transport_thread.is_alive()
            or not callable(abort)
        ):
            return

        try:
            abort()
            app_logger.warning("Angel WebSocket transport required low-level abort after graceful close timeout")
        except Exception as exc:
            app_logger.error(f"Angel WebSocket low-level transport abort failed: {exc}")
            return

        # websocket-client's dispatcher may be sleeping in select(ping_timeout=5)
        # when abort() runs; allow that bounded poll to unwind before declaring
        # an orphan. This is not a reconnect delay for healthy sockets: this path
        # runs only after graceful close already exceeded its timeout.
        transport_thread.join(timeout=6.0)
        still_alive = transport_thread.is_alive()
        with self._lock:
            self._transport_close_timed_out = still_alive
            if not still_alive:
                self._transport_thread = None
        if still_alive:
            app_logger.error("Angel WebSocket transport remained alive after low-level abort")
            _log_transport_thread_stack(transport_thread, phase="after-low-level-abort")
        else:
            app_logger.info("Angel WebSocket transport terminated after low-level abort")

    MarketDataWebSocket.close = close_with_transport_abort
    MarketDataWebSocket._transport_abort_fallback_installed = True


_install_transport_abort_fallback()
