"""Common Angel One subscription manager for strategy-neutral market data.

Batch J owns the single-feed fan-out boundary: strategies register interest in
instruments, while this manager deduplicates broker subscriptions and forwards
ticks to consumer callbacks. Strategy code never opens a broker WebSocket.
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from math import isfinite
from threading import Event, Lock, RLock, Thread, current_thread
import sys
import time
from uuid import uuid4
import traceback
from typing import Any, Callable
from zoneinfo import ZoneInfo

from app.core.config import settings
from app.core.contention_telemetry import InstrumentedRLock

from .contracts import InstrumentKey, NormalizedCallbackDisposition
from .registry import InstrumentDescriptor, InstrumentRegistry, Subscription
from .shared_cache import put_market_data_record
from .normalizer import AngelOneTickNormalizer
from .angel_callback_dispatch import AngelShardCallbackAdapter, CallbackInvocation
from .websocket import MarketDataWebSocket
from .socket_reconnect_backoff import SocketReconnectBackoff
from app.core.logger import app_logger
from app.core.diagnostics import runtime_diagnostics

# Stable runtime type: tests and recovery fault injection may temporarily replace Thread.
_THREAD_TYPE = Thread


@dataclass(frozen=True)
class SocketGroup:
    mode: int
    shard: int = 0

class SubscriptionPlanRejected(ValueError):
    """A deterministic affinity/capacity rejection raised before socket mutation."""



# Broker-wide cooldown/admission also covers direct collectors.
_SHARED_BROKER_COOLDOWN_STATE_LOCK = Lock()
_SHARED_BROKER_CONNECT_ADMISSION_LOCK = Lock()
_SHARED_BROKER_COOLDOWN_UNTIL = 0.0
_SHARED_BROKER_MIN_CONNECT_INTERVAL_SECONDS = 2.0
_SHARED_BROKER_LAST_CONNECT_STARTED_AT = 0.0


def _wait_for_shared_broker_connect_admission(
    should_stop: Callable[[], bool] | None = None,
) -> bool:
    """Wait under the admission lock until cooldown and global pacing both allow connect."""
    global _SHARED_BROKER_LAST_CONNECT_STARTED_AT
    while should_stop is None or not should_stop():
        with _SHARED_BROKER_COOLDOWN_STATE_LOCK:
            now = time.monotonic()
            cooldown_remaining = max(0.0, _SHARED_BROKER_COOLDOWN_UNTIL - now)
            pacing_remaining = max(
                0.0,
                _SHARED_BROKER_LAST_CONNECT_STARTED_AT
                + _SHARED_BROKER_MIN_CONNECT_INTERVAL_SECONDS
                - now,
            )
            wait_for = max(cooldown_remaining, pacing_remaining)
            if wait_for <= 0.0:
                _SHARED_BROKER_LAST_CONNECT_STARTED_AT = now
                return True
        time.sleep(min(max(wait_for, 0.01), 0.1))
    return False


def _mark_socket_auth_stale(socket: Any) -> None:
    """Mark auth stale without letting an optional socket hook break recovery."""
    marker = getattr(socket, "mark_session_stale", None)
    if callable(marker):
        try:
            marker()
        except Exception as exc:
            app_logger.warning("Could not mark Angel session stale after broker limit error: %s", exc)


def shared_broker_cooldown_remaining() -> float:
    with _SHARED_BROKER_COOLDOWN_STATE_LOCK:
        return max(0.0, _SHARED_BROKER_COOLDOWN_UNTIL - time.monotonic())


def apply_shared_broker_cooldown(reason: Any, seconds: float = 60.0) -> bool:
    global _SHARED_BROKER_COOLDOWN_UNTIL
    from app.algo.auth import classify_angel_error
    # A local circuit-open rejection can carry the *previous* broker 429
    # category. It is not another broker response and cannot extend the 429.
    text = str(reason).strip().lower()
    if (classify_angel_error(reason) == "AUTH_CIRCUIT_OPEN"
            or "auth_circuit_open" in text or "authentication circuit open" in text):
        return False
    if not any(term in text for term in ("429", "connection limit exceeded", "too many connections", "maximum connection")):
        return False
    with _SHARED_BROKER_COOLDOWN_STATE_LOCK:
        _SHARED_BROKER_COOLDOWN_UNTIL = max(_SHARED_BROKER_COOLDOWN_UNTIL, time.monotonic() + max(0.0, seconds))
        remaining = max(0.0, _SHARED_BROKER_COOLDOWN_UNTIL - time.monotonic())
    app_logger.warning("Angel shared connection-limit cooldown activated for %.1fs category=BROKER_RATE_LIMIT_429", remaining)
    return True


def connect_with_shared_broker_admission(
    socket: Any,
    connect_kwargs: dict[str, Any],
    should_stop: Callable[[], bool] | None = None,
    cooldown_seconds: float = 60.0,
) -> bool:
    """Run a direct Angel connect only after the broker-wide 429 cooldown."""
    with _SHARED_BROKER_CONNECT_ADMISSION_LOCK:
        if not _wait_for_shared_broker_connect_admission(should_stop):
            return False
        # MarketDataWebSocket.connect returns on handshake success/failure; its
        # run_forever loop now lives in a separate tracked transport thread.
        if should_stop is not None and should_stop():
            return False
        try:
            socket.connect(**connect_kwargs)
        except Exception as exc:
            if apply_shared_broker_cooldown(exc, cooldown_seconds):
                _mark_socket_auth_stale(socket)
            raise
    return True


_INDIA_TIMEZONE = ZoneInfo("Asia/Kolkata")


def _nse_session_decision(now: datetime | None = None):
    """Evaluate NSE F&O session state using the authoritative holiday/special-session policy."""
    from app.scanner.iv_skew_flip.nse_fno_session import NSEFnoSessionPolicy

    current = (now or datetime.now(_INDIA_TIMEZONE)).astimezone(_INDIA_TIMEZONE)
    return NSEFnoSessionPolicy().evaluate(int(current.timestamp() * 1_000_000_000))


def _is_regular_trading_window(now: datetime | None = None) -> bool:
    """Tick silence is actionable only in a verified NSE F&O session.

    Use the same holiday/special-session policy as broker-native IV polling.
    This gate affects silence detection only; actual disconnect and retirement
    recovery must still work outside market hours.
    """
    return _nse_session_decision(now).is_open


def _safe_connect_error_text(exc: Any) -> str:
    """Sanitize broker/SDK/auth exceptions while preserving benign local test messages."""
    from app.algo.auth import sanitize_angel_error
    from app.core.exceptions import TradingAppException

    text = str(exc or "")
    lowered = text.lower()
    if (
        isinstance(exc, TradingAppException)
        and exc.name in {"LoginError", "AngelAuthCircuitOpen", "WebSocketAuthError", "WebSocketConnectionError"}
    ) or any(
        marker in lowered
        for marker in ("loginbypassword", "generatetoken", "totp", "password", "clientcode", "x-privatekey", "jwttoken", "feedtoken")
    ):
        return sanitize_angel_error(exc)
    return text


class CommonWebSocketManager:
    # The production Shared Index manager delegates cache publication to its
    # durable-admission state owner. General-purpose managers retain ingress cache writes.
    PUBLISH_SHARED_CACHE_ON_INGRESS = True
    # Generic immediate-cache consumers retain their legacy source ordering.
    # The durable shared owner explicitly delegates delayed observations to
    # provider-sequence fencing and source-time-ordered state/history.
    ALLOW_DELAYED_PROVIDER_TIMESTAMPS = False
    RECONNECT_BACKOFF_ENABLED = False

    """Maintain at most three shared Angel sessions and fan out ticks."""

    def __init__(
        self,
        registry: InstrumentRegistry | None = None,
        socket_factory: Callable[[], Any] = MarketDataWebSocket,
        exchange_type_resolver: Callable[[InstrumentKey], int] | None = None,
        *,
        async_callback_dispatch: bool = False,
        callback_dispatch_capacity: int = 2048,
        auth_cooldown_provider: Callable[[], float] | None = None,
    ) -> None:
        self.registry = registry or InstrumentRegistry()
        self._socket_factory = socket_factory
        self._auth_cooldown_provider = auth_cooldown_provider
        if not isinstance(async_callback_dispatch, bool):
            raise TypeError("async_callback_dispatch must be a bool")
        if isinstance(callback_dispatch_capacity, bool) or not isinstance(callback_dispatch_capacity, int) or callback_dispatch_capacity < 1:
            raise ValueError("callback_dispatch_capacity must be a positive integer")
        self._async_callback_dispatch = async_callback_dispatch
        self._callback_dispatch_capacity = callback_dispatch_capacity
        self._callback_adapters: dict[SocketGroup, tuple[int, AngelShardCallbackAdapter]] = {}
        self._callback_dispatch_retired_faults: dict[str, dict[str, Any]] = {}
        # A callback worker can outlive its bounded stop wait when a consumer
        # callback blocks. Retain only lifecycle metadata until that worker exits.
        self._retired_callback_workers: dict[str, dict[str, Any]] = {}
        # Failed callback-retirement worker/watcher starts remain queued for the
        # shared recovery supervisor; never lose ownership on Thread.start failure.
        self._callback_retirement_start_pending: dict[str, dict[str, Any]] = {}
        # Ownership is published before a stop thread starts and is retained
        # until it either exits or hands off the still-live callback to the reaper.
        self._callback_retirement_inflight: dict[str, dict[str, Any]] = {}
        # One manager-owned nonblocking reaper replaces a daemon join thread
        # per timed-out callback generation. Retain actual worker ownership.
        self._callback_retirement_watch_pending: dict[str, dict[str, Any]] = {}
        self._resolve_exchange_type = exchange_type_resolver or self._default_exchange_type
        self._sockets: dict[SocketGroup, Any] = {}
        self._socket_tokens: dict[SocketGroup, set[tuple[int, str]]] = {}
        # Keep active broker instruments on their existing shard when the
        # subscription set grows; sorted-list repacking can otherwise move
        # hundreds of live tokens and force avoidable socket replacement.
        self._shard_assignments: dict[int, dict[tuple[int, str], int]] = {}
        self._max_tokens_per_socket = 1000
        self._max_sockets = 3
        self._shutdown_reconcile_lock_timeout_seconds = 2.0
        # One process-wide budget for the complete manager close path. Keep
        # this below systemd's stop deadline so ASGI can finish its lifespan.
        self._shutdown_total_timeout_seconds = 18.0
        self._callbacks: dict[str, Callable[[dict[str, Any]], None]] = {}
        self._record_callbacks: dict[str, Callable[[Any], None]] = {}
        self._record_observers: dict[str, Callable[..., None]] = {}
        self._transport_observers: dict[str, Callable[..., None]] = {}
        # Serialize observer delivery with the final shutdown barrier.
        self._transport_observer_dispatch_lock = RLock()
        self._normalizer = AngelOneTickNormalizer()
        # Process-unique namespace prevents provider sequence resets after restart
        # from colliding with identities written by a previous manager process.
        self._provider_process_session_id = uuid4().hex
        self._lock = InstrumentedRLock("common-websocket-manager")
        self._reconcile_lock = RLock()
        # State and admission are shared across all Angel WebSocket components.
        self._broker_cooldown_seconds = 60.0
        self._delivery_errors = 0
        self._missing_callback_routes = 0
        self._missing_descriptor_records = 0
        self._normalized_records_emitted = 0
        self._normalized_delayed_source_records = 0
        # Distinguish successful normalization from a record actually accepted by its consumer.
        self._normalized_records_delivered = 0
        self._raw_callback_attempts = 0
        self._raw_callback_successes = 0
        # Per-owner callback timing complements shard-level queue/worker metrics.
        self._consumer_callback_metrics: dict[str, dict[str, dict[str, int]]] = {}
        self._slow_consumer_callback_ns = 250_000_000
        self._missing_exchange_type_frames = 0
        self._ambiguous_token_frames = 0
        self._normalized_delivery_errors = 0
        self._normalized_exact_duplicate_rejections = 0
        self._normalized_lane_fenced_rejections = 0
        self._normalized_admission_rejections = 0
        self._normalized_owner_inactive_rejections = 0
        self._wrong_group_token_frames = 0
        self._last_delivery_error: str | None = None
        self._normalizer_errors = 0
        self._last_normalizer_error: str | None = None
        self._ticks_received = 0
        # Count every current-generation callback before parsing/routing. This
        # separates "broker sent no frames" from "frames arrived but could not
        # be mapped to a registered instrument".
        self._raw_frames_received = 0
        # Token-level telemetry is read-only: it does not alter routing,
        # subscription cadence, or socket recovery behavior.
        self._raw_frames_by_instrument: dict[str, int] = defaultdict(int)
        # Explicit socket-group attribution; the legacy map above is mode:exchange_type:token.
        self._raw_frames_by_socket_instrument: dict[str, int] = defaultdict(int)
        self._invalid_frame_types = 0
        self._missing_token_frames = 0
        self._invalid_exchange_type_frames = 0
        self._unmatched_frames = 0
        self._exchange_mismatch_frames = 0
        self._last_raw_frame_at: float | None = None
        self._runtime_started_at = time.time()
        self._ticks_by_exchange: dict[str, int] = defaultdict(int)
        self._last_tick: dict[str, Any] | None = None
        # Highest valid exchange timestamp observed across normalized instruments.
        # Arrival order is not timestamp order, so older ticks must not regress freshness.
        self._latest_tick_timestamp_ns: int | None = None
        # A fresh MCX/BFO tick must never make the NSE/NFO feed look healthy.
        # Track source timestamps independently for each Angel exchange type.
        self._latest_tick_timestamp_ns_by_exchange_type: dict[int, int] = {}
        self._latest_tick_timestamp_ns_by_group_exchange: dict[tuple[SocketGroup, int], int] = {}
        # Provider timestamp high-water marks are per instrument, not merely
        # per exchange: one busy option must not suppress another option's ticks.
        self._latest_provider_timestamp_ns_by_instrument: dict[InstrumentKey, int] = {}
        self._last_exchange_tick_received_at: dict[int, float] = {}
        self._last_raw_frame_at_by_exchange_type: dict[tuple[SocketGroup, int], float] = {}
        self._socket_created_at: dict[SocketGroup, float] = {}
        self._connect_admission_granted_at: dict[tuple[SocketGroup, int], float] = {}
        # Keep transport activity, successful routing, and consumer delivery as
        # separate clocks; a mapping/callback issue must not masquerade as a dead socket.
        self._last_raw_frame_at_by_group: dict[SocketGroup, float] = {}
        # SDK ingress is independent of asynchronous routing/delivery. Store
        # generation alongside the clock so retired data cannot keep a new
        # connection alive. One entry per group/exchange, not per generation.
        self._async_ingress_by_group: dict[SocketGroup, tuple[int, float]] = {}
        self._async_ingress_by_exchange: dict[tuple[SocketGroup, int], tuple[int, float]] = {}
        self._last_successful_route_at: dict[SocketGroup, float] = {}
        self._last_data_at: dict[SocketGroup, float] = {}
        # None means this socket generation has not delivered a tick to any consumer yet.
        self._last_successful_delivery_at: dict[SocketGroup, float | None] = {}
        # Identify socket generations so late Angel callbacks from a replaced
        # socket cannot be counted as live data for the new/absent group.
        self._socket_generation: dict[SocketGroup, int] = {}
        # Keep generation counters monotonic after an active socket is removed.
        self._socket_generation_counter: dict[SocketGroup, int] = {}
        # One connect worker per current socket generation. Recovery and the
        # periodic supervisor can race to request the same generation.
        self._connect_started_generation: dict[SocketGroup, int] = {}
        # Track sockets waiting for broker-wide connect admission so reconcile
        # does not mistake a queued handshake for a confirmed disconnect.
        self._connect_pending_generation: dict[SocketGroup, int] = {}
        # Preserve an exact generation retirement claim until its connect worker exits.
        self._connect_retirement_claims: set[tuple[SocketGroup, int]] = set()
        self._retirement_reconciled_generation_by_group: dict[SocketGroup, int] = {}
        self._silent_feed_timeout_seconds = 30.0
        # A broker handshake can fail without firing on_error/on_close, leaving
        # MarketDataWebSocket.connecting stuck True forever. Bound that state.
        self._connect_timeout_seconds = 15.0
        # Never let a broker connect call hold reconciliation hostage. A call
        # that does not return promptly continues in a daemon worker while the
        # recovery supervisor remains free to replace its stale socket.
        self._connect_call_wait_seconds = 0.25
        # Subscription APIs can block inside the SDK too; bound those calls so
        # they cannot monopolize the reconciliation lock and stop recovery.
        self._socket_call_wait_seconds = 2.0
        self._route_index: dict[
            SocketGroup, dict[tuple[int, str], list[tuple[str, InstrumentKey]]]
        ] = {}
        self._recovery_stop = Event()
        self._recovery_wakeup = Event()
        self._recovery_thread: Thread | None = None
        self._closed = False
        self._recovery_interval_seconds = 5.0
        self._closed_market_recovery_interval_seconds = float(
            getattr(settings, "ANGEL_CLOSED_MARKET_RECOVERY_INTERVAL_SECONDS", 300.0)
        )
        self._connect_failures = 0
        self._auth_connect_deferred = 0
        self._last_connect_failure = None
        self._socket_failure_events = 0
        self._last_socket_failure = None
        # Coalesce callback-triggered recovery per shard. The periodic supervisor
        # remains the fallback, but duplicate SDK callbacks must not spawn a
        # burst of close/recovery workers for the same failed generation.
        self._failure_recovery_groups: set[SocketGroup] = set()
        self._failure_recovery_generation_by_group: dict[SocketGroup, int] = {}
        # Globally admit at most one callback-triggered recovery worker; other shard failures are coalesced for the supervisor.
        self._failure_recovery_worker_active = False
        self._failure_recovery_pending_groups: set[SocketGroup] = set()
        self._failure_recovery_pending_versions: dict[SocketGroup, int] = {}
        # Keep ownership of invalidated sockets until their close is actually
        # scheduled. If the callback recovery worker cannot start, the periodic
        # supervisor can retire these transports instead of orphaning them.
        self._failure_recovery_pending_transports: dict[SocketGroup, dict[str, Any]] = {}
        # All SDK transport failure callbacks hand off to the shared supervisor.
        self._callback_integrity_fault_pending: dict[SocketGroup, tuple[Any, int]] = {}
        self._socket_failure_callback_pending: dict[SocketGroup, tuple[Any, int, str]] = {}
        self._failure_recovery_admission_rejections = 0
        # Retired transports remain visible until their close worker actually exits.
        # Store metadata only; never retain broker frames or authentication payloads.
        self._retired_transports: dict[str, dict[str, Any]] = {}
        # Socket invalidation and tracked-retirement publication are separate
        # lock acquisitions. Keep that short hand-off visible to the global
        # broker-session budget, including established sockets with no connect
        # worker bookkeeping left.
        self._retirement_handoff_pending: set[tuple[str, int]] = set()
        # If the bounded close worker itself cannot start, retain its exact task
        # and keep the retired-session admission fence until a worker is started.
        self._retired_transport_close_pending: dict[str, dict[str, Any]] = {}
        # Watchers are required to release retired-session admission after the
        # close worker exits. Retain watcher targets when thread creation fails.
        self._retired_transport_watch_pending: dict[str, dict[str, Any]] = {}
        # Subscribe/unsubscribe SDK workers may outlive the bounded caller wait.
        # Track active workers only (bounded by operations in flight), and keep
        # aggregate counters so late completion remains observable without leaks.
        self._socket_operation_workers: dict[str, dict[str, Any]] = {}
        self._socket_operation_events: dict[str, Event] = {}
        self._socket_operation_worker_sequence = 0
        # Coalesce late completion handoffs by shard and monotonic operation ID.
        self._late_operation_reconcile_pending: dict[SocketGroup, int] = {}
        self._socket_operation_worker_late_completions = 0
        self._socket_operation_worker_late_failures = 0
        self._socket_operation_worker_admission_rejections = 0
        self._socket_operation_worker_timeouts = 0
        self._socket_operation_worker_failures = 0
        self._group_reconnect = SocketReconnectBackoff(self.RECONNECT_BACKOFF_ENABLED)
        self._recovery_attempts = 0
        self._last_recovery_at = None
        self._recovery_backoff_max_seconds = 60.0
        self._recovery_backoff_current_seconds = self._recovery_interval_seconds
        self._recovery_backoff_errors = 0
        self._recovery_backoff_resets = 0
        self._recovery_backoff_last_error: str | None = None

    def _create_socket(self) -> Any:
        """Create a socket whose reconnect policy is owned by this manager."""
        if self._socket_factory is MarketDataWebSocket:
            # The shared manager must be the sole reconnect supervisor; the
            # wrapper's private retry loop could otherwise open orphan sessions
            # after this manager has replaced a failed socket.
            return self._socket_factory(auto_reconnect=False)
        return self._socket_factory()

    @staticmethod
    def _default_exchange_type(key: InstrumentKey) -> int:
        value = key.exchange.strip().upper()
        mapping = {"NSE": 1, "NFO": 2, "BSE": 3, "BFO": 4, "MCX": 5, "NCDEX": 7}
        if value not in mapping:
            raise ValueError(f"unsupported exchange for Angel One WebSocket: {value}")
        return mapping[value]

    @staticmethod
    def _has_provider_timestamp(payload: Any) -> bool:
        """Do not treat the normalizer's local-clock fallback as source freshness."""
        if not isinstance(payload, dict):
            return False
        for name in (
            "exchange_timestamp_ns", "timestamp_ns", "exchange_timestamp",
            "exchange_timestamp_ms", "timestamp", "feed_time",
        ):
            value = payload.get(name)
            if value is None or isinstance(value, bool):
                continue
            try:
                number = float(value)
            except (TypeError, ValueError, OverflowError):
                continue
            # A provider timestamp must be a real positive epoch value. Treat
            # zero/negative/sentinel values as missing so the normalizer's local
            # fallback can never be mistaken for exchange-time freshness.
            if isfinite(number) and number > 0:
                return True
        return False

    @staticmethod
    def _consumer_name(consumer: str) -> str:
        value = str(consumer).strip()
        if not value:
            raise ValueError("consumer is required")
        return value

    def _invoke_consumer_callback(
        self, consumers: tuple[str, ...], callback_kind: str,
        callback: Callable[..., Any], *args: Any,
    ) -> Any:
        """Measure one invocation while preserving its return/exception semantics.

        Shared raw callback objects remain deduplicated and are attributed to the
        sorted set of consumers that registered that exact callable.
        """
        owner = (consumers[0] if len(consumers) == 1 else "|".join(sorted(set(consumers)))) or "unknown"
        started_ns = time.monotonic_ns()
        outcome = "success"
        try:
            result = callback(*args)
            if callback_kind == "normalized" and result is NormalizedCallbackDisposition.EXACT_DUPLICATE_REJECTED:
                outcome = "duplicate_rejected"
            elif callback_kind == "normalized" and result is NormalizedCallbackDisposition.LANE_FENCED_REJECTED:
                outcome = "lane_fenced_rejected"
            elif callback_kind == "normalized" and result is NormalizedCallbackDisposition.ADMISSION_REJECTED:
                outcome = "admission_rejected"
            elif callback_kind == "normalized" and result is NormalizedCallbackDisposition.OWNER_INACTIVE_REJECTED:
                outcome = "owner_inactive_rejected"
            return result
        except Exception:
            outcome = "error"
            raise
        finally:
            duration_ns = max(0, time.monotonic_ns() - started_ns)
            with self._lock:
                by_kind = self._consumer_callback_metrics.setdefault(owner, {})
                metrics = by_kind.setdefault(callback_kind, {
                    "attempts": 0, "successes": 0, "errors": 0, "slow": 0,
                    "exact_duplicate_rejections": 0, "lane_fenced_rejections": 0,
                    "admission_rejections": 0, "owner_inactive_rejections": 0,
                    "duration_total_ns": 0, "duration_max_ns": 0,
                })
                metrics["attempts"] += 1
                metric_key = {
                    "success": "successes", "error": "errors",
                    "duplicate_rejected": "exact_duplicate_rejections",
                    "lane_fenced_rejected": "lane_fenced_rejections",
                    "admission_rejected": "admission_rejections",
                    "owner_inactive_rejected": "owner_inactive_rejections",
                }[outcome]
                metrics[metric_key] += 1
                metrics["duration_total_ns"] += duration_ns
                metrics["duration_max_ns"] = max(metrics["duration_max_ns"], duration_ns)
                if duration_ns >= self._slow_consumer_callback_ns:
                    metrics["slow"] += 1

    def register_callback(self, consumer: str, callback: Callable[[dict[str, Any]], None]) -> None:
        consumer = self._consumer_name(consumer)
        if not callable(callback):
            raise TypeError("callback must be callable")
        with self._lock:
            self._callbacks[consumer] = callback

    def unregister_callback(self, consumer: str) -> None:
        with self._lock:
            self._callbacks.pop(self._consumer_name(consumer), None)

    def register_normalized_callback(self, consumer: str, callback: Callable[[Any], None]) -> None:
        """Register a callback receiving canonical MarketDataRecord values."""
        consumer = self._consumer_name(consumer)
        if not callable(callback):
            raise TypeError("callback must be callable")
        with self._lock:
            self._record_callbacks[consumer] = callback

    def unregister_normalized_callback(self, consumer: str) -> None:
        with self._lock:
            self._record_callbacks.pop(self._consumer_name(consumer), None)

    def register_normalized_observer(self, consumer: str, callback: Callable[..., None]) -> None:
        """Register an additive observer with transport trust metadata.

        Signature: (record, group, generation, authenticated, connection_current,
        received_monotonic_ns). SmartAPI currently exposes no independently
        verified auth acknowledgement, so authenticated is always False.
        """
        consumer = self._consumer_name(consumer)
        if not callable(callback):
            raise TypeError("callback must be callable")
        with self._lock:
            self._record_observers[consumer] = callback

    def unregister_normalized_observer(self, consumer: str) -> None:
        with self._lock:
            self._record_observers.pop(self._consumer_name(consumer), None)

    def register_transport_observer(self, consumer: str, callback: Callable[..., None]) -> None:
        """Register additive transport lifecycle observer: (event, group, generation, received_ns)."""
        consumer = self._consumer_name(consumer)
        if not callable(callback):
            raise TypeError("callback must be callable")
        with self._lock:
            self._transport_observers[consumer] = callback

    def unregister_transport_observer(self, consumer: str) -> None:
        with self._lock:
            self._transport_observers.pop(self._consumer_name(consumer), None)

    def _notify_transport_observers(self, event: str, group: SocketGroup, generation: int, received_ns: int) -> None:
        # Hold the dispatch gate through callback completion. close() takes the
        # same gate after marking the manager closed, without holding _lock.
        with self._transport_observer_dispatch_lock:
            with self._lock:
                active_generation = (
                    not self._closed
                    and self._socket_generation.get(group) == generation
                    and group in self._sockets
                )
                retiring_generation = (
                    event == "CLOSED"
                    and self._socket_generation_counter.get(group) == generation
                )
                current = active_generation or retiring_generation
                observers = tuple(self._transport_observers.values()) if current else ()
            for observer in observers:
                try:
                    observer(event, group, generation, received_ns)
                except Exception as exc:
                    with self._lock:
                        self._delivery_errors += 1
                        self._last_delivery_error = f"transport observer {type(exc).__name__}: {exc}"
                    runtime_diagnostics.record(
                        component="Common Market Feed",
                        error_type="TransportObserverError",
                        message=str(exc),
                        context={"event": "transport_observer", "group": f"{group.mode}:{group.shard}", "generation": generation},
                    )

    def subscribe(self, consumer: str, keys: list[InstrumentKey], mode: int = 1) -> tuple[Subscription, ...]:
        # Serialize registry mutation with reconciliation. Without this outer
        # transaction, a rejected capacity change can leave a consumer registered
        # even though no socket/route was admitted.
        with self._reconcile_lock:
            return self._subscribe_serialized(consumer, keys, mode)

    def _subscribe_serialized(self, consumer: str, keys: list[InstrumentKey], mode: int = 1) -> tuple[Subscription, ...]:
        consumer = self._consumer_name(consumer)
        if not keys:
            return ()
        if not isinstance(mode, int) or isinstance(mode, bool) or mode not in (1, 2, 3, 4):
            raise ValueError("mode must be one of Angel One WebSocket modes 1, 2, 3, or 4")
        with self._lock:
            if self._closed:
                raise RuntimeError("CommonWebSocketManager is closed")
            consumer_before = self.registry.snapshot_consumer(consumer)
            before = {
                sub.key: sub.mode
                for sub in self.registry.subscriptions()
                if consumer in sub.consumers
            }
            for key in keys:
                if not isinstance(key, InstrumentKey):
                    raise TypeError("keys must contain InstrumentKey values")
                if self.registry.get(key) is None:
                    raise KeyError(f"instrument is not registered: {key.value}")
            for key in keys:
                self.registry.subscribe(consumer, key, mode=mode)
            after = {
                sub.key: sub.mode
                for sub in self.registry.subscriptions()
                if consumer in sub.consumers
            }
            added = len(after.keys() - before.keys())
            removed = len(before.keys() - after.keys())
            changed_mode = sum(1 for key in before.keys() & after.keys() if before[key] != after[key])
            if added or removed or changed_mode:
                app_logger.info(
                    f"Common feed subscription mutation operation=subscribe consumer={consumer} "
                    f"added={added} removed={removed} mode_changed={changed_mode} "
                    f"consumer_subscriptions={len(after)} total_subscriptions={len(self.registry.subscriptions())}"
                )
        self._ensure_recovery_supervisor()
        try:
            self._reconcile()
        except SubscriptionPlanRejected:
            # Affinity/capacity planning rejects before committing socket or
            # route state. Restore this consumer's exact prior modes so a
            # rejected subscribe cannot leave ghost registry ownership behind.
            with self._lock:
                self.registry.restore_consumer(consumer, consumer_before)
            raise
        with self._lock:
            return tuple(sub for sub in self.registry.subscriptions() if consumer in sub.consumers)

    def unsubscribe(self, consumer: str, keys: list[InstrumentKey] | None = None) -> None:
        with self._reconcile_lock:
            self._unsubscribe_serialized(consumer, keys)

    def _unsubscribe_serialized(self, consumer: str, keys: list[InstrumentKey] | None = None) -> None:
        consumer = self._consumer_name(consumer)
        with self._lock:
            before = {
                sub.key: sub.mode
                for sub in self.registry.subscriptions()
                if consumer in sub.consumers
            }
            targets = keys if keys is not None else list(self.registry.active_keys())
            for key in targets:
                self.registry.unsubscribe(consumer, key)
            after = {
                sub.key: sub.mode
                for sub in self.registry.subscriptions()
                if consumer in sub.consumers
            }
            removed = len(before.keys() - after.keys())
            changed_mode = sum(1 for key in before.keys() & after.keys() if before[key] != after[key])
            if removed or changed_mode:
                app_logger.info(
                    f"Common feed subscription mutation operation=unsubscribe consumer={consumer} "
                    f"added=0 removed={removed} mode_changed={changed_mode} "
                    f"consumer_subscriptions={len(after)} total_subscriptions={len(self.registry.subscriptions())}"
                )
        self._reconcile()

    def resubscribe(self, consumer: str, keys: list[InstrumentKey], mode: int = 1) -> tuple[dict[str, Any], ...]:
        """Refresh selected tokens on their current socket without changing ownership.

        The operation is intentionally wire-only: registry routes and the
        existing WebSocket remain authoritative. It refuses shared ownership
        and disconnected/stale socket generations rather than silently creating
        another socket or removing a peer's subscription.
        """
        normalized = tuple(dict.fromkeys(keys))
        if not normalized:
            raise ValueError("at least one instrument is required")
        consumer = self._consumer_name(consumer)
        if not isinstance(mode, int) or isinstance(mode, bool) or mode not in (1, 2, 3, 4):
            raise ValueError("mode must be one of Angel One WebSocket modes 1, 2, 3, or 4")
        results: list[dict[str, Any]] = []
        with self._reconcile_lock:
            targets = []
            with self._lock:
                if self._closed:
                    raise RuntimeError("CommonWebSocketManager is closed")
                for key in normalized:
                    subscription = next(
                        (item for item in self.registry.subscriptions() if item.key == key),
                        None,
                    )
                    if subscription is None or consumer not in subscription.consumers:
                        raise KeyError(f"consumer does not currently own {key.value}")
                    if subscription.consumers != frozenset({consumer}):
                        raise RuntimeError(f"cannot resubscribe shared token ownership for {key.value}")
                    if subscription.mode != mode:
                        raise RuntimeError(
                            f"requested mode {mode} does not match active mode {subscription.mode} for {key.value}"
                        )
                    pair = (self._resolve_exchange_type(key), key.token.strip())
                    route = next(
                        (
                            (group, routes[pair])
                            for group, routes in self._route_index.items()
                            if group.mode == mode and pair in routes
                        ),
                        None,
                    )
                    if route is None or not any(owner == consumer for owner, _route_key in route[1]):
                        raise RuntimeError(f"active socket route is missing for {key.value}")
                    group = route[0]
                    socket = self._sockets.get(group)
                    generation = self._socket_generation.get(group)
                    if socket is None or not bool(getattr(socket, "connected", False)):
                        raise RuntimeError(f"current socket is not connected for {key.value}; defer to lane recovery")
                    if pair not in self._socket_tokens.get(group, set()):
                        raise RuntimeError(f"current socket does not own token pair for {key.value}")
                    targets.append((key, pair, group, socket, generation))

            for key, pair, group, socket, generation in targets:
                # Keep network writes outside the manager state lock while the
                # reconcile lock prevents concurrent registry/socket rehomes.
                try:
                    self._unsubscribe_pairs(socket, mode, {pair})
                    self._subscribe_pairs(socket, mode, {pair})
                except Exception:
                    # If the unsubscribe reached the socket but the subscribe
                    # send failed, make one best-effort restore attempt before
                    # surfacing the recovery failure to the supervisor.
                    try:
                        self._subscribe_pairs(socket, mode, {pair})
                    except Exception:
                        pass
                    raise
                with self._lock:
                    if self._sockets.get(group) is not socket or self._socket_generation.get(group) != generation:
                        raise RuntimeError(f"socket generation changed during token resubscribe for {key.value}")
                results.append({
                    "instrument_key": key.value,
                    "consumer": consumer,
                    "mode": mode,
                    "socket_group": f"{group.mode}:{group.shard}",
                    "socket_generation": generation,
                    "subscription_request_sent": True,
                    "broker_acknowledgement_observed": False,
                    "socket_owner_unchanged": True,
                })
        return tuple(results)

    def clear_consumer(self, consumer: str) -> None:
        with self._reconcile_lock:
            self._clear_consumer_serialized(consumer)

    def _clear_consumer_serialized(self, consumer: str) -> None:
        consumer = self._consumer_name(consumer)
        with self._lock:
            before = sum(1 for sub in self.registry.subscriptions() if consumer in sub.consumers)
            removed = self.registry.clear_consumer(consumer)
            self._callbacks.pop(consumer, None)
            self._record_callbacks.pop(consumer, None)
            self._record_observers.pop(consumer, None)
            self._transport_observers.pop(consumer, None)
            total = len(self.registry.subscriptions())
            if removed:
                app_logger.info(
                    f"Common feed subscription mutation operation=clear_consumer consumer={consumer} "
                    f"removed={removed} consumer_subscriptions_before={before} total_subscriptions_after={total}"
                )
        self._reconcile()

    def _preferred_socket_pairs(
        self,
    ) -> dict[int, dict[tuple[int, str], int]]:
        """Return one unambiguous preferred lane for each active broker token."""
        affinity_by_pair: dict[tuple[int, tuple[int, str]], set[int | None]] = defaultdict(set)
        descriptors_by_pair: dict[
            tuple[int, tuple[int, str]], set[InstrumentDescriptor]
        ] = defaultdict(set)
        for sub in self.registry.subscriptions():
            # snapshot() is also used by diagnostics during recovery. Keep it
            # readable when a test double or partially initialized registry
            # exposes a placeholder instead of a complete Subscription.
            key = getattr(sub, "key", None)
            mode = getattr(sub, "mode", None)
            if key is None or mode is None:
                continue
            descriptor = self.registry.get(key)
            if descriptor is None:
                continue
            exchange_type = self._resolve_exchange_type(key)
            pair = (exchange_type, str(key.token).strip())
            identity = (mode, pair)
            affinity_by_pair[identity].add(descriptor.preferred_socket_lane)
            descriptors_by_pair[identity].add(descriptor)

        preferred: dict[int, dict[tuple[int, str], int]] = defaultdict(dict)
        for (mode, pair), lanes in affinity_by_pair.items():
            if len(descriptors_by_pair[(mode, pair)]) > 1:
                raise ValueError(
                    "ambiguous broker token affinity: one exchange/token maps to "
                    "multiple instrument descriptors"
                )
            locked_lanes = {lane for lane in lanes if lane is not None}
            if len(locked_lanes) > 1 or (locked_lanes and None in lanes):
                raise ValueError(
                    "ambiguous broker token affinity: one exchange/token maps to "
                    "conflicting locked and unclassified instruments"
                )
            if locked_lanes:
                preferred[mode][pair] = next(iter(locked_lanes))
        return preferred

    def _build_shard_assignments(
        self,
        pairs_by_mode: dict[int, set[tuple[int, str]]],
        preferred_pairs_by_mode: dict[int, dict[tuple[int, str], int]] | None = None,
    ) -> dict[int, dict[tuple[int, str], int]]:
        """Pin classified instruments to their dedicated lane and keep others separate.

        A lane reservation is instrument-level: one options consumer can therefore
        have NIFTY weekly contracts on lane 0 and BANKNIFTY monthly contracts on
        lane 1. Unclassified instruments are never allowed to occupy a reserved
        lane. If the remaining physical socket budget cannot hold them separately,
        reconciliation fails closed before mutating socket or route state.
        """
        preferred_pairs_by_mode = preferred_pairs_by_mode or {}
        result: dict[int, dict[tuple[int, str], int]] = {}
        for mode, pairs in pairs_by_mode.items():
            preferred = preferred_pairs_by_mode.get(mode, {})
            if not set(preferred).issubset(pairs):
                raise ValueError("preferred socket affinity references an inactive instrument")
            if any(
                isinstance(lane, bool) or not isinstance(lane, int)
                or lane not in (0, 1, 2)
                for lane in preferred.values()
            ):
                raise ValueError("locked instrument socket lane must be 0, 1, or 2")

            reserved_lanes = set(preferred.values())
            assignments = dict(preferred)
            previous = self._shard_assignments.get(mode, {})
            # Preserve adaptive placements only when they do not collide with a
            # newly reserved locked lane. A collision is intentionally rehomed.
            for pair in pairs - assignments.keys():
                old_lane = previous.get(pair)
                if old_lane is not None and old_lane not in reserved_lanes:
                    assignments[pair] = old_lane

            occupancy: dict[int, int] = defaultdict(int)
            for shard_index in assignments.values():
                occupancy[shard_index] += 1

            # Locked lanes cannot spill into another shard without violating
            # the user's three-socket topology. Enforce the same per-socket
            # token ceiling for pinned instruments as for adaptive placement.
            oversized_locked_lanes = {
                lane: count
                for lane, count in occupancy.items()
                if lane in reserved_lanes and count > self._max_tokens_per_socket
            }
            if oversized_locked_lanes:
                lane, count = sorted(oversized_locked_lanes.items())[0]
                raise ValueError(
                    f"locked socket lane {lane} exceeds token limit: "
                    f"{count} instruments; maximum is {self._max_tokens_per_socket}"
                )

            for pair in sorted(pairs - assignments.keys()):
                available = next(
                    (
                        shard_index for shard_index in sorted(set(occupancy) | set(range(3)))
                        if shard_index not in reserved_lanes
                        and occupancy[shard_index] < self._max_tokens_per_socket
                    ),
                    None,
                )
                if available is None:
                    available = 0
                    while available in reserved_lanes or occupancy[available] >= self._max_tokens_per_socket:
                        available += 1
                assignments[pair] = available
                occupancy[available] += 1
            result[mode] = assignments
        return result

    def _reconcile_after_obsolete_close(self, obsolete_group: SocketGroup) -> None:
        """Resume reconciliation after an obsolete socket is fully retired.

        A close worker can finish concurrently with application shutdown. In
        that case the shutdown fence must win: do not turn expected teardown
        into a failed reconciliation attempt.
        """
        with self._lock:
            if self._closed:
                return
        try:
            with self._reconcile_lock:
                with self._lock:
                    if self._closed:
                        return
                self._reconcile()
        except Exception as exc:
            app_logger.warning(
                "Common feed reconcile after obsolete close failed group={} error={}",
                f"{obsolete_group.mode}:{obsolete_group.shard}", exc,
            )

    def _reconcile(self) -> None:
        """Pack subscriptions while keeping broker I/O outside the state lock."""
        with self._reconcile_lock:
            with self._lock:
                if self._closed:
                    raise RuntimeError("CommonWebSocketManager is closed")
                try:
                    grouped: dict[int, dict[int, set[str]]] = defaultdict(lambda: defaultdict(set))
                    for sub in self.registry.subscriptions():
                        exchange_type = self._resolve_exchange_type(sub.key)
                        grouped[sub.mode][exchange_type].add(sub.key.token.strip())

                    desired_tokens: dict[SocketGroup, set[tuple[int, str]]] = {}
                    route_index: dict[
                        SocketGroup, dict[tuple[int, str], list[tuple[str, InstrumentKey]]]
                    ] = defaultdict(lambda: defaultdict(list))

                    groups_by_mode: dict[int, list[tuple[int, str]]] = defaultdict(list)
                    for mode, exchanges in grouped.items():
                        for exchange_type, tokens in exchanges.items():
                            for token in sorted(tokens):
                                groups_by_mode[mode].append((exchange_type, token))

                    # Derive preferred lanes from registered instrument metadata,
                    # not consumer names. This is required because the single options
                    # owner intentionally spans NIFTY weekly and BANKNIFTY monthly.
                    pairs_by_mode = {
                        mode: set(pairs) for mode, pairs in groups_by_mode.items()
                    }
                    preferred_pairs_by_mode = self._preferred_socket_pairs()

                    # Keep adaptive consumers out of reserved locked lanes. If all
                    # three dedicated lanes are occupied, unsupported instruments
                    # require another physical session and are rejected by the
                    # existing global budget gate below rather than silently mixed.
                    next_assignments = self._build_shard_assignments(
                        pairs_by_mode, preferred_pairs_by_mode,
                    )
                    for mode, assignments in next_assignments.items():
                        for pair, shard_index in assignments.items():
                            shard = SocketGroup(mode=mode, shard=shard_index)
                            desired_tokens.setdefault(shard, set()).add(pair)

                    if len(desired_tokens) > self._max_sockets:
                        raise ValueError(
                            f"Angel One global WebSocket limit exceeded: {len(desired_tokens)} "
                            f"sessions required; maximum is {self._max_sockets}"
                        )

                except ValueError as exc:
                    raise SubscriptionPlanRejected(str(exc)) from exc

                # Commit the placement only after validating the global socket
                # budget, so a rejected addition cannot corrupt existing routing.
                self._shard_assignments = next_assignments
                self._group_reconnect.retain(set(desired_tokens))

                for sub in self.registry.subscriptions():
                    exchange_type = self._resolve_exchange_type(sub.key)
                    pair = (exchange_type, sub.key.token.strip())
                    shard_index = next_assignments[sub.mode][pair]
                    shard = SocketGroup(mode=sub.mode, shard=shard_index)
                    for consumer in sub.consumers:
                        route_index[shard][pair].append((consumer, sub.key))

                self._route_index = {group: dict(tokens) for group, tokens in route_index.items()}
                active_instrument_keys = {sub.key for sub in self.registry.subscriptions()}
                # Retain timestamp high-water marks only for active contracts;
                # a long-running scanner must not accumulate every expired token.
                for inactive_key in self._latest_provider_timestamp_ns_by_instrument.keys() - active_instrument_keys:
                    self._latest_provider_timestamp_ns_by_instrument.pop(inactive_key, None)
                existing = dict(self._sockets)
                previous_tokens = {group: set(tokens) for group, tokens in self._socket_tokens.items()}

                # Free obsolete groups before opening replacement/missing groups.
                # Otherwise a recovery from an unexpected group can temporarily
                # exceed Angel One's global three-session limit.
                stale_groups = [group for group in self._sockets if group not in desired_tokens]
                if stale_groups:
                    consumer_counts: dict[str, int] = defaultdict(int)
                    for sub in self.registry.subscriptions():
                        for consumer in sub.consumers:
                            consumer_counts[consumer] += 1
                    app_logger.info(
                        f"Common feed reconcile obsolete groups={sorted(f'{group.mode}:{group.shard}' for group in stale_groups)} "
                        f"desired_groups={sorted(f'{group.mode}:{group.shard}' for group in desired_tokens)} "
                        f"existing_groups={sorted(f'{group.mode}:{group.shard}' for group in self._sockets)} "
                        f"subscriptions={len(self.registry.subscriptions())} "
                        f"consumer_counts={dict(sorted(consumer_counts.items()))}"
                    )
                for group in stale_groups:
                    generation = self._socket_generation_counter.get(group)
                    if generation is not None:
                        self._retirement_handoff_pending.add(
                            (f"{group.mode}:{group.shard}", generation)
                        )
                stale_sockets = [self._sockets.pop(group) for group in stale_groups]
                for group in stale_groups:
                    self._socket_tokens.pop(group, None)
                    self._socket_created_at.pop(group, None)
                    self._last_data_at.pop(group, None)
                    self._last_raw_frame_at_by_group.pop(group, None)
                    self._last_successful_route_at.pop(group, None)
                    self._last_successful_delivery_at.pop(group, None)
                    self._retire_callback_adapter_locked(group)
                    self._socket_generation.pop(group, None)

            for group, socket in zip(stale_groups, stale_sockets):
                def _reconcile_after_obsolete_close(obsolete_group=group):
                    self._reconcile_after_obsolete_close(obsolete_group)
                self._close_socket_tracked(
                    socket, group=group,
                    generation=self._socket_generation_counter.get(group),
                    reason="obsolete_group", on_finished=_reconcile_after_obsolete_close,
                )

            reconcile_errors: list[Exception] = []
            probe_attempted = False
            for group, pairs in desired_tokens.items():
                socket = existing.get(group)
                if socket is None:
                    # The failed generation is still being closed. Do not admit
                    # its replacement until the bounded close attempt completes.
                    with self._lock:
                        if (
                            group in self._failure_recovery_groups
                            or self._has_pending_socket_operation_locked(group)
                        ):
                            continue
                if socket is not None:
                    # A transport can become unusable before its SDK wrapper
                    # publishes the close callback. Never send incremental
                    # subscribe/unsubscribe operations to a known-dead socket.
                    now_mono = time.monotonic()
                    with self._lock:
                        created_at = self._socket_created_at.get(group, now_mono)
                        pending_generation = self._connect_pending_generation.get(group)
                        current_generation = self._socket_generation.get(group)
                        connect_timeout = self._pending_connect_timeout_locked(group, current_generation)
                    # Test doubles and third-party wrappers may not expose a
                    # connection-state property. Treat an unknown state as
                    # unknown, not as a confirmed disconnect; otherwise every
                    # reconcile can discard a healthy shared socket.
                    connected_state = getattr(socket, "connected", None)
                    connecting = bool(getattr(socket, "connecting", False))
                    connect_timed_out = connecting and (
                        now_mono - created_at >= self._connect_timeout_seconds
                    )
                    connect_pending = (
                        pending_generation == current_generation
                        and now_mono - created_at < connect_timeout
                    )
                    disconnected = connected_state is False and (
                        not connecting or connect_timed_out
                    ) and not connect_pending
                    if disconnected:
                        retired_generation = self._socket_generation_counter.get(group, 0)
                        with self._lock:
                            if self._sockets.get(group) is socket:
                                self._group_reconnect.failed(group, retired_generation, time.monotonic(), "RECONCILE_DISCONNECTED")
                                self._sockets.pop(group, None)
                                self._socket_tokens.pop(group, None)
                                self._socket_created_at.pop(group, None)
                                self._last_data_at.pop(group, None)
                                self._last_raw_frame_at_by_group.pop(group, None)
                                self._last_successful_route_at.pop(group, None)
                                self._last_successful_delivery_at.pop(group, None)
                                self._retire_callback_adapter_locked(group)
                                self._socket_generation.pop(group, None)
                                # Retirement is also a recovery lifecycle: block a
                                # replacement while the old transport is still closing.
                                self._failure_recovery_groups.add(group)
                                self._failure_recovery_generation_by_group[group] = retired_generation
                        def _resume_after_retired_close(retired_group=group, failed_generation=retired_generation):
                            try:
                                with self._reconcile_lock:
                                    with self._lock:
                                        self._clear_failure_recovery_group_locked(retired_group, failed_generation)
                                    self._reconcile()
                            except Exception as exc:
                                app_logger.warning(
                                    "Common feed reconcile after retired close failed group=%s: %s",
                                    f"{retired_group.mode}:{retired_group.shard}", exc,
                                )
                        close_worker = self._close_socket_tracked(
                            socket, group=group,
                            generation=retired_generation,
                            reason="reconcile_disconnected",
                            on_finished=_resume_after_retired_close,
                        )
                        socket = None
                        if close_worker.is_alive():
                            continue
                        with self._lock:
                            self._clear_failure_recovery_group_locked(group, retired_generation)
                if socket is None:
                    # Retirement is a per-shard replacement fence, while broker
                    # capacity is global. A stuck shard must not block an unrelated
                    # missing shard when a physical session slot is still available.
                    with self._lock:
                        if (self._has_retired_transport_for_group_locked(group)
                                or self._has_callback_retirement_for_group_locked(group)):
                            continue
                        if self._group_reconnect.blocked(group, time.monotonic()):
                            continue
                        # Do not create a placeholder that spends its handshake
                        # deadline waiting for a known broker-wide rate limit.
                        if self._group_reconnect.enabled and self._broker_cooldown_remaining() > 0.0:
                            continue
                        if self._auth_connect_cooldown_remaining() > 0.0:
                            self._auth_connect_deferred += 1
                            continue
                        # During a multi-shard outage (0 connected sockets and prior
                        # connect failures), admit only a single lightweight recovery
                        # probe per pass rather than hammering auth/broker with all
                        # missing groups simultaneously.
                        probe_only = (
                            self._group_reconnect.enabled
                            and len(self._sockets) == 0
                            and self._connect_failures > 0
                        )
                        if probe_only and probe_attempted:
                            continue
                        occupied_sessions = self._broker_session_occupancy_locked()
                        if occupied_sessions >= self._max_sockets:
                            continue
                        if self._closed:
                            return
                    if probe_only:
                        probe_attempted = True
                    try:
                        socket = self._create_socket()
                    except Exception as exc:
                        # A factory failure has not allocated a broker generation.
                        # Preserve registry intent and attempt eligible siblings.
                        reconcile_errors.append(exc)
                        app_logger.warning(
                            "Common feed shard factory failed; continuing other required shards group=%s error=%s",
                            f"{group.mode}:{group.shard}", type(exc).__name__,
                        )
                        continue
                    subscriptions = self._group_subscriptions(pairs)
                    with self._lock:
                        if self._closed:
                            shutdown_race = True
                            generation = None
                        else:
                            shutdown_race = False
                            generation = self._socket_generation_counter.get(group, 0) + 1
                            self._socket_generation_counter[group] = generation
                            self._socket_generation[group] = generation
                            # A new socket generation must prove its own exchange
                            # freshness; never inherit a previous generation's tick.
                            for freshness_key in [
                                key for key in self._latest_tick_timestamp_ns_by_group_exchange
                                if key[0] == group
                            ]:
                                self._latest_tick_timestamp_ns_by_group_exchange.pop(freshness_key, None)
                            # Register before broker I/O so early SDK callbacks see
                            # an authoritative generation in the manager registry.
                            self._sockets[group] = socket
                            self._socket_tokens[group] = set(pairs)
                            now = time.monotonic()
                            self._socket_created_at[group] = now
                            self._last_raw_frame_at_by_group[group] = now
                            self._last_successful_route_at.pop(group, None)
                            self._last_data_at[group] = now
                            self._last_successful_delivery_at[group] = None
                    if shutdown_race:
                        self._close_socket_tracked(
                            socket, group=group, generation=None,
                            reason="manager_shutdown_race", timeout=2.0,
                        )
                        return
                    self._install_callback_adapter(group, generation)
                    try:
                        self._start_socket_connect(
                            socket=socket,
                            group=group,
                            pairs=pairs,
                            subscriptions=subscriptions,
                            generation=generation,
                        )
                    except Exception as exc:
                        # One shard's immediate handshake failure must not prevent
                        # later required shards from getting their first connect attempt.
                        # Keep the subscription intent; the recovery supervisor retries
                        # the failed shard once its old transport has closed.
                        reconcile_errors.append(exc)
                        safe_err = _safe_connect_error_text(exc)
                        app_logger.warning(
                            "Common feed shard connect failed; continuing other required shards group=%s error=%s: %s",
                            f"{group.mode}:{group.shard}", type(exc).__name__, safe_err,
                        )
                        if getattr(exc, "name", None) == "AngelAuthCircuitOpen":
                            break
                else:
                    # Keep the old acknowledged token set while the broker is
                    # cooling down. Updating it here would lose the pending
                    # delta, so recovery could never apply it after cooldown.
                    if self._broker_cooldown_remaining() > 0.0:
                        continue
                    removed = previous_tokens.get(group, set()) - pairs
                    added = pairs - previous_tokens.get(group, set())
                    try:
                        if removed:
                            self._run_socket_operation_bounded(
                                socket=socket,
                                group=group,
                                operation=lambda: self._unsubscribe_pairs(socket, group.mode, removed),
                                operation_name="unsubscribe",
                            )
                        if added:
                            self._run_socket_operation_bounded(
                                socket=socket,
                                group=group,
                                operation=lambda: self._subscribe_pairs(socket, group.mode, added),
                                operation_name="subscribe",
                            )
                    except Exception as exc:
                        # The operation helper owns retirement and pending-delta
                        # fences. Do not acknowledge the failed token set, but
                        # allow other eligible shards to reconcile this pass.
                        reconcile_errors.append(exc)
                        continue
                    with self._lock:
                        self._socket_tokens[group] = set(pairs)

            if reconcile_errors:
                # Preserve the first error for the caller/supervisor, after
                # attempting all eligible shards under existing broker fences.
                raise reconcile_errors[0]

    @staticmethod
    def _is_broker_connection_limit_error(reason: Any) -> bool:
        text = str(reason).strip().lower()
        return (
            "429" in text
            or "connection limit exceeded" in text
            or "too many connections" in text
            or "maximum connection" in text
        )

    def _apply_broker_cooldown(self, reason: Any) -> bool:
        """Atomically pause new Angel socket connects after a connection-limit error."""
        if not self._is_broker_connection_limit_error(reason):
            return False
        return apply_shared_broker_cooldown(reason, self._broker_cooldown_seconds)

    def _broker_cooldown_remaining(self) -> float:
        return shared_broker_cooldown_remaining()

    def _auth_connect_cooldown_remaining(self) -> float:
        if not self._group_reconnect.enabled:
            return 0.0
        # The production owner explicitly binds its auth instance because
        # its factory is a closure, not the MarketDataWebSocket class.
        if self._auth_cooldown_provider is not None:
            return self._auth_cooldown_provider()
        if self._socket_factory is MarketDataWebSocket:
            from app.algo.auth import AngelOneAuth
            return AngelOneAuth.shared_connect_cooldown_remaining()
        # Custom factories can own unrelated/injected credentials.
        return 0.0

    def _pending_connect_timeout_locked(self, group: SocketGroup, generation: int | None) -> float:
        base_timeout = max(1.0, float(self._connect_timeout_seconds))
        if generation is not None and (group, generation) in self._connect_admission_granted_at:
            return base_timeout
        return max(
            base_timeout * max(1, int(self._max_sockets)) + 15.0,
            60.0,
        )

    def _handle_control_message(
        self, group: SocketGroup, socket: Any, generation: int, payload: Any
    ) -> None:
        """Handle broker JSON text control/rejection frames for a shard."""
        if not isinstance(payload, Mapping):
            return
        error_code = str(payload.get("errorCode") or "").strip()
        error_message = str(payload.get("errorMessage") or "").strip()
        correlation_id = str(payload.get("correlationID") or "").strip()
        if not error_code and not error_message:
            return
        app_logger.warning(
            "Common feed broker control rejection group=%s generation=%s correlation_id=%s error_code=%s error_message=%s",
            f"{group.mode}:{group.shard}", generation, correlation_id or "unknown",
            error_code or "none", error_message[:240] or "none",
        )
        reason = f"BROKER_SUBSCRIPTION_REJECTED:{error_code or error_message}"
        self._handle_socket_failure(group, socket, generation, reason)

    def _handle_socket_failure(
        self, group: SocketGroup, socket: Any, generation: int, reason: Any
    ) -> None:
        """Record a failure without blocking the SDK transport callback thread."""
        reason_text = str(reason)
        with self._lock:
            if (
                self._closed
                or self._sockets.get(group) is not socket
                or self._socket_generation.get(group) != generation
            ):
                return
            existing = self._socket_failure_callback_pending.get(group)
            # Coalesce duplicate callbacks for the same generation, retaining a
            # broker-limit reason if any callback reports one.
            if existing is None or existing[0] is not socket or existing[1] != generation:
                self._socket_failure_callback_pending[group] = (socket, generation, reason_text)
            elif (
                self._is_broker_connection_limit_error(reason_text)
                and not self._is_broker_connection_limit_error(existing[2])
            ):
                self._socket_failure_callback_pending[group] = (socket, generation, reason_text)
            self._recovery_wakeup.set()

    def _start_socket_connect(
        self,
        *,
        socket: Any,
        group: SocketGroup,
        pairs: set[tuple[int, str]],
        subscriptions: dict[int, list[str]],
        generation: int,
    ) -> None:
        """Start broker I/O without holding the reconcile lock while it blocks."""
        with self._lock:
            if (
                self._closed
                or self._sockets.get(group) is not socket
                or self._socket_generation.get(group) != generation
            ):
                return
            if self._connect_started_generation.get(group) == generation:
                return
            self._connect_started_generation[group] = generation
            self._connect_pending_generation[group] = generation

        completed = Event()
        failure: dict[str, Exception] = {}

        def _connect() -> None:
            try:
                connect_kwargs = {
                    "mode": group.mode,
                    "subscriptions": subscriptions,
                    "correlation_id": f"common-{group.mode}-{group.shard}",
                    "on_data": lambda message: self._dispatch_transport_data(group, socket, message, generation),
                    "on_failure": lambda reason: self._handle_socket_failure(group, socket, generation, reason),
                }
                if isinstance(socket, MarketDataWebSocket):
                    # The manager owns reconnect policy. Do not let the wrapper
                    # perform several hidden retries before supervisor recovery.
                    connect_kwargs["reconnect_attempts"] = 0
                    connect_kwargs["reconnect_delay_seconds"] = 0.0
                    connect_kwargs["on_lifecycle"] = (
                        lambda event, received_ns: self._notify_transport_observers(
                            event, group, generation, received_ns
                        )
                    )
                    connect_kwargs["on_control_message"] = (
                        lambda payload: self._handle_control_message(group, socket, generation, payload)
                    )
                # Keep broker-wide admission through handshake success/failure.
                # MarketDataWebSocket.connect now starts run_forever in a tracked
                # thread and returns once the handshake outcome is known.
                def _still_current() -> bool:
                    with self._lock:
                        return (
                            self._sockets.get(group) is socket
                            and self._socket_generation.get(group) == generation
                            and not self._closed
                        )
                if not _still_current():
                    # Another lifecycle path already invalidated and registered
                    # this generation's retirement. Its close watcher owns the
                    # socket; a second untracked close would bypass deduplication.
                    return
                # A replacement worker may already be queued for admission
                # while another shard's close is still in flight. Re-check
                # retirement after acquiring the global lock, not only when
                # creating the placeholder socket.
                while _still_current():
                    with self._lock:
                        # Keep the replacement fence local to this shard. Other
                        # retired shards consume global capacity, but must not
                        # prevent this handshake when a session slot remains.
                        admission_blocked = (
                            self._has_retired_transport_for_group_locked(group)
                            or self._has_callback_retirement_for_group_locked(group)
                            or self._broker_session_occupancy_locked() > self._max_sockets
                        )
                    if not admission_blocked:
                        break
                    time.sleep(0.05)
                if not _still_current():
                    # Another lifecycle path already invalidated and registered
                    # this generation's retirement. Its close watcher owns the
                    # socket; a second untracked close would bypass deduplication.
                    return
                # Admission is process-wide, not merely a timestamp check:
                # hold the same lock through handshake completion and orphan
                # retirement so another manager/collector cannot overlap it.
                with _SHARED_BROKER_CONNECT_ADMISSION_LOCK:
                    if not _wait_for_shared_broker_connect_admission(
                        should_stop=lambda: not _still_current()
                    ):
                        self._close_socket_bounded(socket)
                        return
                    with self._lock:
                        if not (
                            self._sockets.get(group) is socket
                            and self._socket_generation.get(group) == generation
                            and not self._closed
                        ):
                            stale_before_connect = True
                        else:
                            stale_before_connect = False
                            admitted_at = time.monotonic()
                            self._socket_created_at[group] = admitted_at
                            self._connect_admission_granted_at[(group, generation)] = admitted_at
                    if stale_before_connect:
                        self._close_socket_bounded(socket)
                        return
                    try:
                        socket.connect(**connect_kwargs)
                    except Exception as connect_exc:
                        # A timed-out/retired connect worker may fail after a
                        # newer generation has replaced it. Only the current
                        # generation is allowed to affect shared broker cooldown
                        # or authentication state.
                        with self._lock:
                            is_current_failure = (
                                self._sockets.get(group) is socket
                                and self._socket_generation.get(group) == generation
                                and not self._closed
                            )
                            if is_current_failure and self._apply_broker_cooldown(connect_exc):
                                _mark_socket_auth_stale(socket)
                        raise
                    # Check and retire a late successful handshake before
                    # releasing admission; its broker session still consumes
                    # one connection slot until the transport actually exits.
                    with self._lock:
                        is_current_after_connect = (
                            self._sockets.get(group) is socket
                            and self._socket_generation.get(group) == generation
                        )
                    if not is_current_after_connect:
                        # Claiming retirement is atomic and remains visible after
                        # the watcher removes its active record.
                        self._close_socket_tracked(
                            socket, group=group, generation=generation,
                            reason="late_connect_success",
                            on_finished=lambda: self._reconcile_after_retirement(group, generation),
                        )
                        return
            except Exception as exc:
                failure["exception"] = exc
                from app.algo.auth import classify_angel_error
                auth_deferred = isinstance(socket, MarketDataWebSocket) and classify_angel_error(exc) == "AUTH_CIRCUIT_OPEN"
                # A queued worker may have lost admission to a different
                # shard's newly opened circuit. Retire it normally, but do
                # not present a suppressed local call as a failed handshake.
                if not auth_deferred:
                    self._notify_transport_observers("ERROR", group, generation, time.monotonic_ns())
                # Keep this exception path non-blocking: _start_socket_connect
                # waits briefly for immediate failures, so waiting here for the
                # reconcile lock would hide the original broker error from its
                # caller. The state lock plus generation check protects a newer
                # replacement; the recovery supervisor serializes the rebuild.
                with self._lock:
                    is_current = (
                        not self._closed
                        and self._sockets.get(group) is socket
                        and self._socket_generation.get(group) == generation
                    )
                    if is_current:
                        if not auth_deferred:
                            self._group_reconnect.failed(group, generation, time.monotonic(), "CONNECT_FAILURE")
                        self._failure_recovery_groups.add(group)
                        self._failure_recovery_generation_by_group[group] = generation
                        self._sockets.pop(group, None)
                        self._socket_tokens.pop(group, None)
                        self._socket_created_at.pop(group, None)
                        self._last_data_at.pop(group, None)
                        self._last_raw_frame_at_by_group.pop(group, None)
                        self._last_successful_route_at.pop(group, None)
                        self._last_successful_delivery_at.pop(group, None)
                        self._retire_callback_adapter_locked(group)
                        self._socket_generation.pop(group, None)
                        safe_error = _safe_connect_error_text(exc)
                        if auth_deferred:
                            self._auth_connect_deferred += 1
                        else:
                            self._connect_failures += 1
                            self._last_connect_failure = {
                                "group": f"{group.mode}:{group.shard}",
                                "error_type": type(exc).__name__,
                                "error": safe_error,
                                "failed_at_ns": time.time_ns(),
                                "subscriptions": len(pairs),
                            }
                if is_current and not auth_deferred:
                    runtime_diagnostics.record(
                        component="Common Market Feed",
                        error_type=type(exc).__name__,
                        message=safe_error,
                        context={
                            "event": "socket_connect",
                            "group": f"{group.mode}:{group.shard}",
                            "subscriptions": len(pairs),
                        },
                    )
                    app_logger.warning(
                        "Common feed socket connect failed group=%s error=%s: %s",
                        group, type(exc).__name__, safe_error,
                    )
                if is_current:
                    def _resume_after_connect_failure(failed_group=group, failed_generation=generation):
                        # This callback can run while _reconcile is waiting for
                        # the connect result; don't acquire its lock or deadlock
                        # the caller that must receive the original exception.
                        with self._lock:
                            self._clear_failure_recovery_group_locked(failed_group, failed_generation)
                    close_worker = self._close_socket_tracked(
                        socket, group=group, generation=generation, reason="connect_failure",
                        on_finished=_resume_after_connect_failure, timeout=0.1,
                    )
                # Return the connect exception after state and close gating are set,
                # without waiting for any later supervisor reconciliation.
                completed.set()
            finally:
                with self._lock:
                    if self._connect_pending_generation.get(group) == generation:
                        self._connect_pending_generation.pop(group, None)
                    self._connect_retirement_claims.discard((group, generation))
                completed.set()

        worker = Thread(
            target=_connect,
            name=f"common-ws-connect-{group.mode}-{group.shard}",
            daemon=True,
        )
        try:
            worker.start()
        except Exception as exc:
            # Thread creation can fail under process/thread pressure. Since the
            # connect body never ran, release its admission markers and leave the
            # untouched placeholder eligible for a later reconcile retry.
            with self._lock:
                if self._connect_pending_generation.get(group) == generation:
                    self._connect_pending_generation.pop(group, None)
                if self._connect_started_generation.get(group) == generation:
                    self._connect_started_generation.pop(group, None)
                self._connect_retirement_claims.discard((group, generation))
                is_current = (
                    not self._closed
                    and self._sockets.get(group) is socket
                    and self._socket_generation.get(group) == generation
                )
                if is_current:
                    self._group_reconnect.failed(group, generation, time.monotonic(), "CONNECT_WORKER_START_FAILURE")
                    self._connect_failures += 1
                    self._last_connect_failure = {
                        "group": f"{group.mode}:{group.shard}",
                        "error_type": type(exc).__name__,
                        "error": f"connect worker start failed: {exc}",
                        "failed_at_ns": time.time_ns(),
                        "subscriptions": len(pairs),
                    }
            if is_current:
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=f"connect worker start failed: {exc}",
                    context={
                        "event": "socket_connect_worker_start",
                        "group": f"{group.mode}:{group.shard}",
                        "generation": generation,
                        "subscriptions": len(pairs),
                    },
                )
            raise RuntimeError(
                f"Unable to start WebSocket connect worker for group "
                f"{group.mode}:{group.shard}: {type(exc).__name__}: {exc}"
            ) from exc
        # Keep the old immediate-error behavior for callers/tests, but cap how
        # long reconcile waits. If connect hangs, the recovery loop can replace
        # the socket after _connect_timeout_seconds instead of waiting on this
        # thread while holding _reconcile_lock.
        if completed.wait(timeout=max(0.01, self._connect_call_wait_seconds)):
            error = failure.get("exception")
            if error is not None:
                raise error

    def _clear_failure_recovery_group_locked(self, group: SocketGroup, generation: int) -> None:
        if self._failure_recovery_generation_by_group.get(group) == generation:
            self._failure_recovery_generation_by_group.pop(group, None)
            self._failure_recovery_groups.discard(group)

    def _acknowledge_pending_failure_locked(self, group: SocketGroup, version: int) -> None:
        if self._failure_recovery_pending_versions.get(group) == version:
            self._failure_recovery_pending_versions.pop(group, None)
            self._failure_recovery_pending_groups.discard(group)

    def _schedule_socket_failure_recovery(
        self, group: SocketGroup, socket: Any, generation: int, reason: str
    ) -> None:
        """Invalidate a failed current socket and recover off the SDK callback thread."""
        # A failure callback can arrive while _reconcile() is holding a
        # snapshot of the current sockets. Serialize invalidation with that
        # snapshot so reconcile cannot accidentally keep operating on a failed
        # socket and publish it as current again.
        with self._reconcile_lock:
            with self._lock:
                if self._closed or (
                    self._sockets.get(group) is not socket
                    or self._socket_generation.get(group) != generation
                ):
                    return
                if self._failure_recovery_generation_by_group.get(group) == generation:
                    return
                self._group_reconnect.failed(group, generation, time.monotonic(), "SOCKET_FAILURE_CALLBACK")
                self._failure_recovery_groups.add(group)
                self._failure_recovery_generation_by_group[group] = generation
                self._sockets.pop(group, None)
                self._socket_tokens.pop(group, None)
                self._socket_created_at.pop(group, None)
                self._last_data_at.pop(group, None)
                self._last_raw_frame_at_by_group.pop(group, None)
                self._last_successful_route_at.pop(group, None)
                self._last_successful_delivery_at.pop(group, None)
                self._retire_callback_adapter_locked(group)
                self._socket_generation.pop(group, None)
                self._socket_failure_events += 1
                self._last_socket_failure = {
                    "group": f"{group.mode}:{group.shard}",
                    "reason": str(reason),
                    "failed_at_ns": time.time_ns(),
                    "generation": generation,
                }
        runtime_diagnostics.record(
            component="Common Market Feed",
            error_type="AngelSocketFailure",
            message=str(reason),
            context={"event": "socket_failure_callback", "group": f"{group.mode}:{group.shard}", "generation": generation},
        )
        app_logger.warning(
            f"Common feed socket failure callback group={group} generation={generation} "
            f"reason={reason!r}; scheduling immediate recovery"
        )

        def _recover_after_close() -> None:
            try:
                with self._lock:
                    if self._closed:
                        self._clear_failure_recovery_group_locked(group, generation)
                        return
                # Admission remains blocked through close completion and recovery,
                # preventing a late close callback from overlapping a new worker.
                self.recover_disconnected(min_age_seconds=0.0, silent_age_seconds=-1.0)
                with self._reconcile_lock:
                    with self._lock:
                        pending = self._failure_recovery_pending_transports.get(group)
                        if pending is not None and pending.get("generation") == generation:
                            self._failure_recovery_pending_transports.pop(group, None)
                        self._clear_failure_recovery_group_locked(group, generation)
                    self._reconcile()
            except Exception as exc:
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=str(exc),
                    context={"event": "failure_triggered_recovery", "group": f"{group.mode}:{group.shard}"},
                )
                app_logger.warning(
                    "Common feed failure-triggered recovery failed group=%s; supervisor will retry: %s",
                    group, exc,
                )
                # Only clear a failed generation's marker when no replacement
                # has become current. Never erase a newer generation's failure.
                with self._reconcile_lock:
                    with self._lock:
                        if group not in self._sockets:
                            self._clear_failure_recovery_group_locked(group, generation)
            finally:
                with self._lock:
                    pending = self._failure_recovery_pending_transports.get(group)
                    if pending is not None and pending.get("generation") == generation:
                        self._failure_recovery_pending_transports.pop(group, None)
                    self._failure_recovery_worker_active = False

        def _recover() -> None:
            try:
                with self._lock:
                    pending = self._failure_recovery_pending_transports.get(group)
                    if pending is not None and pending.get("generation") == generation:
                        pending["close_scheduled"] = True
                close_worker = self._close_socket_tracked(
                    socket, group=group, generation=generation, reason="failure_callback",
                    on_finished=_recover_after_close,
                )
                # The tracked retirement completion resumes recovery, including
                # when close completed inside the bounded wait.
                return
            except Exception as exc:
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=str(exc),
                    context={"event": "failure_triggered_recovery", "group": f"{group.mode}:{group.shard}"},
                )
                app_logger.warning(
                    "Common feed failure-triggered recovery failed group=%s; supervisor will retry: %s",
                    group, exc,
                )
                with self._lock:
                    pending = self._failure_recovery_pending_transports.get(group)
                    if pending is not None and pending.get("generation") == generation:
                        pending["close_scheduled"] = False
                    self._failure_recovery_pending_groups.add(group)
                    self._failure_recovery_pending_versions[group] = (
                        self._failure_recovery_pending_versions.get(group, 0) + 1
                    )
                    self._failure_recovery_worker_active = False

        # A simultaneous shard outage must not spawn one recovery thread per
        # callback. Keep per-group invalidation, coalesce the rest, and let the
        # shared supervisor reconcile the full desired registry.
        coalesced = False
        pending_version = 0
        with self._lock:
            if self._failure_recovery_worker_active:
                pending_version = self._failure_recovery_pending_versions.get(group, 0) + 1
                self._failure_recovery_pending_versions[group] = pending_version
                self._failure_recovery_pending_groups.add(group)
                self._failure_recovery_admission_rejections += 1
                coalesced = True
            else:
                self._failure_recovery_worker_active = True

        if coalesced:
            # Recovery work is coalesced, but every failed transport still
            # needs its own tracked close. Otherwise its socket is orphaned
            # outside _sockets/_retired_transports and can leak broker sessions.
            def _resume_coalesced_recovery(failed_group=group):
                try:
                    with self._lock:
                        if self._closed:
                            self._clear_failure_recovery_group_locked(failed_group, generation)
                            self._acknowledge_pending_failure_locked(failed_group, pending_version)
                            return
                    with self._reconcile_lock:
                        # Keep this generation's failure visible until a full
                        # registry reconcile succeeds; acknowledge only the exact
                        # pending version captured when this close was scheduled.
                        with self._lock:
                            pending = self._failure_recovery_pending_transports.get(failed_group)
                            if pending is not None and pending.get("generation") == generation:
                                self._failure_recovery_pending_transports.pop(failed_group, None)
                            self._clear_failure_recovery_group_locked(failed_group, generation)
                        self._reconcile()
                        with self._lock:
                            self._acknowledge_pending_failure_locked(failed_group, pending_version)
                except Exception as exc:
                    app_logger.warning(
                        "Common feed coalesced recovery close completion failed group=%s: %s",
                        f"{failed_group.mode}:{failed_group.shard}", exc,
                    )
                finally:
                    with self._lock:
                        pending = self._failure_recovery_pending_transports.get(failed_group)
                        if pending is not None and pending.get("generation") == generation:
                            self._failure_recovery_pending_transports.pop(failed_group, None)

            # A coalesced shard still owns a physical broker session until
            # retirement completion. Reserve it before scheduling the close
            # so a thread-start/scheduler error cannot orphan the transport.
            with self._lock:
                self._failure_recovery_pending_transports[group] = {
                    "socket": socket,
                    "generation": generation,
                    "reason": str(reason),
                    "on_finished": _resume_coalesced_recovery,
                    "close_scheduled": True,
                }
            try:
                self._close_socket_tracked(
                    socket, group=group, generation=generation,
                    reason="coalesced_failure_callback",
                    on_finished=_resume_coalesced_recovery,
                )
            except Exception as exc:
                with self._lock:
                    pending = self._failure_recovery_pending_transports.get(group)
                    if pending is not None and pending.get("generation") == generation:
                        pending["close_scheduled"] = False
                app_logger.warning(
                    "Coalesced WebSocket close scheduling failed; supervisor will retry group=%s: %s",
                    f"{group.mode}:{group.shard}", exc,
                )
            return

        def _recover_with_admission() -> None:
            try:
                _recover()
            except Exception:
                # If close scheduling fails before the completion callback is
                # registered, release admission so the supervisor can retry.
                with self._lock:
                    self._clear_failure_recovery_group_locked(group, generation)
                    self._failure_recovery_worker_active = False

        with self._lock:
            self._failure_recovery_pending_transports[group] = {
                "socket": socket,
                "generation": generation,
                "reason": str(reason),
                "on_finished": _recover_after_close,
                "close_scheduled": False,
            }
        worker = Thread(
            target=_recover_with_admission,
            name=f"common-ws-failure-recovery-{group.mode}-{group.shard}",
            daemon=True,
        )
        try:
            worker.start()
        except Exception as exc:
            # The socket has already been invalidated. Retain it for the
            # supervisor's close retry and release the global worker admission.
            with self._lock:
                pending = self._failure_recovery_pending_transports.get(group)
                if pending is not None and pending.get("generation") == generation:
                    pending["close_scheduled"] = False
                self._failure_recovery_worker_active = False
                self._failure_recovery_pending_groups.add(group)
                self._failure_recovery_pending_versions[group] = (
                    self._failure_recovery_pending_versions.get(group, 0) + 1
                )
            runtime_diagnostics.record(
                component="Common Market Feed",
                error_type=type(exc).__name__,
                message=f"failure recovery worker start failed: {exc}",
                context={"event": "failure_recovery_worker_start", "group": f"{group.mode}:{group.shard}", "generation": generation},
            )
            app_logger.warning(
                "Common feed failure recovery worker could not start; supervisor will retry transport retirement group=%s: %s",
                f"{group.mode}:{group.shard}", exc,
            )

    def _retry_pending_failure_transport_closes(self) -> None:
        """Retire invalidated sockets whose callback recovery worker could not start."""
        with self._lock:
            if self._closed:
                return
            pending_items = [
                (group, dict(record))
                for group, record in self._failure_recovery_pending_transports.items()
                if not record.get("close_scheduled")
            ]
            for group, record in pending_items:
                current = self._failure_recovery_pending_transports.get(group)
                if current is not None and current.get("generation") == record.get("generation"):
                    current["close_scheduled"] = True

        for group, record in pending_items:
            try:
                self._close_socket_tracked(
                    record["socket"],
                    group=group,
                    generation=record["generation"],
                    reason="failure_callback_supervisor_retry",
                    on_finished=record["on_finished"],
                )
            except Exception as exc:
                with self._lock:
                    current = self._failure_recovery_pending_transports.get(group)
                    if current is not None and current.get("generation") == record.get("generation"):
                        current["close_scheduled"] = False
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=f"supervisor retry could not schedule failed socket close: {exc}",
                    context={"event": "failure_recovery_close_retry", "group": f"{group.mode}:{group.shard}", "generation": record["generation"]},
                )
                app_logger.warning(
                    "Common feed supervisor could not schedule pending failed-socket close group=%s: %s",
                    f"{group.mode}:{group.shard}", exc,
                )

    def _broker_session_occupancy_locked(self) -> int:
        """Conservative broker-session upper bound; caller must hold manager lock.

        A connect worker can invalidate its socket placeholder just before its
        tracked close record is installed. Count that short hand-off as occupied
        using _connect_pending_generation, but do not double-count it once the
        corresponding retired generation is visible.
        """
        retired_generations = {
            (record.get("group"), record.get("generation"))
            for record in self._retired_transports.values()
        }
        # Account for sockets removed from the active map before their tracked
        # retirement record is published. Both connect hand-off and failure
        # recovery use this transitional state; use identities to avoid counting
        # the same generation twice when both registries briefly reference it.
        unrepresented_generations: set[tuple[str, int]] = set()
        for group, generation in self._connect_pending_generation.items():
            identity = (f"{group.mode}:{group.shard}", generation)
            if group not in self._sockets and identity not in retired_generations:
                unrepresented_generations.add(identity)
        for group, record in self._failure_recovery_pending_transports.items():
            generation = record.get("generation")
            identity = (f"{group.mode}:{group.shard}", generation)
            if identity not in retired_generations:
                unrepresented_generations.add(identity)
        for identity in self._retirement_handoff_pending:
            if identity not in retired_generations:
                unrepresented_generations.add(identity)
        return (
            len(self._sockets)
            + len(self._retired_transports)
            + len(unrepresented_generations)
        )

    def _has_retired_transport_for_group_locked(self, group: SocketGroup) -> bool:
        """Whether a retired generation for this exact shard may still own a broker session.

        Caller must hold the manager lock. Retired records intentionally outlive
        socket-map invalidation until the close worker and underlying transport exit.
        """
        group_key = f"{group.mode}:{group.shard}"
        return any(
            record.get("group") == group_key
            for record in self._retired_transports.values()
        )

    def _has_pending_socket_operation_locked(self, group: SocketGroup) -> bool:
        """Return whether a broker SDK operation still owns this shard.

        Caller must hold the manager lock. Late SDK workers can outlive the
        caller timeout and transport close; replacement admission must wait for
        completion to avoid overlapping mutations on the same shard.
        """
        group_key = f"{group.mode}:{group.shard}"
        return any(
            item.get("group") == group_key
            for item in self._socket_operation_workers.values()
        )


    def _queue_late_operation_reconcile_locked(self, group: SocketGroup, sequence: int) -> None:
        if self._closed:
            return
        self._late_operation_reconcile_pending[group] = max(
            sequence, self._late_operation_reconcile_pending.get(group, 0)
        )
        self._recovery_wakeup.set()

    def _recovery_group_fenced_locked(self, group: SocketGroup, now: float) -> bool:
        """A pending handoff is not ready while its shard cannot be admitted."""
        return (
            group in self._failure_recovery_groups
            or group in self._failure_recovery_pending_transports
            or self._has_pending_socket_operation_locked(group)
            or self._has_retired_transport_for_group_locked(group)
            or self._has_callback_retirement_for_group_locked(group)
            or self._group_reconnect.remaining(group, now) > 0
            or (group not in self._sockets and self._auth_connect_cooldown_remaining() > 0.0)
        )

    def _ready_late_operation_reconciles_locked(self) -> dict[SocketGroup, int]:
        if self._closed or self._broker_cooldown_remaining() > 0.0:
            return {}
        now = time.monotonic()
        return {
            group: sequence
            for group, sequence in self._late_operation_reconcile_pending.items()
            if not self._recovery_group_fenced_locked(group, now)
        }

    def _run_socket_operation_bounded(
        self,
        *,
        socket: Any,
        group: SocketGroup,
        operation: Callable[[], None],
        operation_name: str,
    ) -> None:
        """Run subscribe/unsubscribe outside the caller's blocking path.

        If the SDK call stalls or fails, invalidate that socket generation and
        keep subscription intent in the registry so the recovery loop can build
        a fresh socket with the complete desired token set.
        """
        completed = Event()
        failure: dict[str, Exception] = {}
        started_at = time.monotonic()
        group_key = f"{group.mode}:{group.shard}"
        with self._lock:
            if self._closed:
                raise RuntimeError("WebSocket manager is closed; broker operation rejected")
            # A timed-out SDK call may still be mutating its retired socket.
            # Do not launch another broker operation for the same shard until
            # that worker exits; recovery can retry after this barrier clears.
            if self._has_pending_socket_operation_locked(group):
                self._socket_operation_worker_admission_rejections += 1
                raise RuntimeError(
                    f"WebSocket broker operation still in flight for group {group_key}"
                )
            self._socket_operation_worker_sequence += 1
            operation_sequence = self._socket_operation_worker_sequence
            operation_id = f"op-{operation_sequence}"
            self._socket_operation_workers[operation_id] = {
                "operation_id": operation_id,
                "operation": operation_name,
                "group": f"{group.mode}:{group.shard}",
                "started_at": started_at,
                "timed_out": False,
                "worker_alive": True,
            }
            self._socket_operation_events[operation_id] = completed


        def _run() -> None:
            try:
                operation()
            except Exception as exc:
                failure["exception"] = exc
            finally:
                with self._lock:
                    tracked = self._socket_operation_workers.pop(operation_id, None)
                    self._socket_operation_events.pop(operation_id, None)
                    if tracked is not None:
                        if tracked.get("timed_out"):
                            self._socket_operation_worker_late_completions += 1
                            if "exception" in failure:
                                self._socket_operation_worker_late_failures += 1
                            tracked["outcome"] = "late_error" if "exception" in failure else "late_success"
                        else:
                            tracked["outcome"] = "error" if "exception" in failure else "success"
                        tracked["worker_alive"] = False
                        tracked["completed_at"] = time.monotonic()
                        if tracked.get("timed_out"):
                            self._queue_late_operation_reconcile_locked(group, operation_sequence)
                    # Publish completion and remove worker ownership atomically
                    # to the timeout caller. The worker never reconciles directly.
                    completed.set()

        worker = Thread(
            target=_run,
            name=f"common-ws-{operation_name}-{group.mode}-{group.shard}",
            daemon=True,
        )
        try:
            worker.start()
        except Exception as exc:
            # No SDK call ran. Remove the reservation so a later reconcile or
            # caller retry is not permanently rejected as an in-flight operation.
            with self._lock:
                tracked = self._socket_operation_workers.pop(operation_id, None)
                self._socket_operation_events.pop(operation_id, None)
                if tracked is not None:
                    tracked["worker_alive"] = False
                    tracked["outcome"] = "start_failed"
                    tracked["completed_at"] = time.monotonic()
                    self._socket_operation_worker_failures += 1
                    # Keep the desired subscription delta pending for the
                    # periodic supervisor; it will retry reconciliation once
                    # worker creation is available again.
                    pending_version = self._failure_recovery_pending_versions.get(group, 0) + 1
                    self._failure_recovery_pending_versions[group] = pending_version
                    self._failure_recovery_pending_groups.add(group)
            raise RuntimeError(
                f"Unable to start WebSocket {operation_name} worker for group "
                f"{group_key}: {type(exc).__name__}: {exc}"
            ) from exc
        finished = completed.wait(timeout=max(0.01, self._socket_call_wait_seconds))
        error = failure.get("exception")
        if finished and error is None:
            return
        if not finished:
            with self._lock:
                self._socket_operation_worker_timeouts += 1
                tracked = self._socket_operation_workers.get(operation_id)
                if tracked is not None:
                    tracked["timed_out"] = True
                else:
                    # The worker finished after the wait timed out but before
                    # this lock acquisition. Count and hand off exactly once;
                    # never recurse into reconcile while the old socket is current.
                    self._socket_operation_worker_late_completions += 1
                    if "exception" in failure:
                        self._socket_operation_worker_late_failures += 1
                    self._queue_late_operation_reconcile_locked(group, operation_sequence)
        elif error is not None:
            with self._lock:
                self._socket_operation_worker_failures += 1

        # Never leave a potentially half-mutated socket as authoritative.
        with self._lock:
            is_current = self._sockets.get(group) is socket
            if is_current:
                self._group_reconnect.failed(group, self._socket_generation.get(group), time.monotonic(), "SUBSCRIPTION_OPERATION_FAILURE")
                self._sockets.pop(group, None)
                self._socket_tokens.pop(group, None)
                self._socket_created_at.pop(group, None)
                self._last_data_at.pop(group, None)
                self._last_raw_frame_at_by_group.pop(group, None)
                self._last_successful_route_at.pop(group, None)
                self._last_successful_delivery_at.pop(group, None)
                self._retire_callback_adapter_locked(group)
                self._socket_generation.pop(group, None)

        if is_current:
            failed_generation = self._socket_generation_counter.get(group, 0)
            with self._lock:
                self._failure_recovery_groups.add(group)
                self._failure_recovery_generation_by_group[group] = failed_generation
            def _resume_after_operation_close(failed_group=group, operation_generation=failed_generation):
                # The current reconcile caller owns _reconcile_lock here; only
                # clear the state marker and let the caller unwind on the error.
                with self._lock:
                    self._clear_failure_recovery_group_locked(failed_group, operation_generation)
                    if failed_group in self._late_operation_reconcile_pending:
                        self._recovery_wakeup.set()
            close_worker = self._close_socket_tracked(
                socket, group=group,
                generation=failed_generation,
                reason=f"socket_{operation_name}_failure",
                on_finished=_resume_after_operation_close,
            )
        if not finished:
            error = TimeoutError(
                f"WebSocket {operation_name} call exceeded "
                f"{self._socket_call_wait_seconds:.2f}s for group {group.mode}:{group.shard}"
            )
        assert error is not None
        runtime_diagnostics.record(
            component="Common Market Feed",
            error_type=type(error).__name__,
            message=str(error),
            context={
                "event": f"socket_{operation_name}",
                "group": f"{group.mode}:{group.shard}",
                "timed_out": not finished,
            },
        )
        app_logger.warning(
            "Common feed socket %s failed group=%s error=%s: %s; socket invalidated for recovery",
            operation_name, group, type(error).__name__, error,
        )
        raise error

    def _ensure_recovery_supervisor(self) -> None:
        """Start one process-local self-healing loop for the shared broker feed."""
        with self._lock:
            if self._closed:
                return
            if self._recovery_thread is not None and self._recovery_thread.is_alive():
                return
            self._recovery_stop.clear()
            worker = Thread(
                target=self._recovery_loop,
                name="common-ws-recovery",
                daemon=True,
            )
            self._recovery_thread = worker
            try:
                worker.start()
            except Exception as exc:
                # Thread creation can fail under process/thread pressure. Do not
                # retain an unstarted Thread as if a supervisor were alive: a
                # later subscription/reconcile attempt must be able to retry.
                if self._recovery_thread is worker:
                    self._recovery_thread = None
                self._recovery_stop.set()
                self._recovery_backoff_errors += 1
                self._recovery_backoff_last_error = (
                    f"{type(exc).__name__}: recovery supervisor start failed: {exc}"
                )[:240]
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=f"recovery supervisor start failed: {exc}",
                    context={"event": "recovery_supervisor_worker_start"},
                )
                app_logger.warning(
                    "Common feed recovery supervisor could not start; a later "
                    "subscription/reconcile will retry: %s", exc,
                )

    def _process_pending_callback_integrity_faults(self) -> None:
        with self._lock:
            pending = list(self._callback_integrity_fault_pending.items())
            for group, _ in pending:
                self._callback_integrity_fault_pending.pop(group, None)
        for group, (socket, generation) in pending:
            try:
                self._schedule_socket_failure_recovery(
                    group, socket, generation, "callback_dispatch_integrity_fault"
                )
            except Exception as exc:
                with self._lock:
                    current = self._sockets.get(group) is socket and self._socket_generation.get(group) == generation
                    if current:
                        self._callback_integrity_fault_pending[group] = (socket, generation)
                runtime_diagnostics.record(
                    component="Common Market Feed", error_type=type(exc).__name__,
                    message=str(exc), context={"event": "callback_integrity_fault_handoff", "group": f"{group.mode}:{group.shard}"},
                )

    def _process_pending_socket_failure_callbacks(self) -> None:
        """Apply queued failures in reconcile order; retain events on transient errors."""
        with self._lock:
            pending = list(self._socket_failure_callback_pending.items())
        for group, (socket, generation, reason) in pending:
            try:
                with self._reconcile_lock:
                    with self._lock:
                        is_current = (
                            not self._closed
                            and self._sockets.get(group) is socket
                            and self._socket_generation.get(group) == generation
                        )
                    if is_current:
                        if self._apply_broker_cooldown(reason):
                            _mark_socket_auth_stale(socket)
                        self._schedule_socket_failure_recovery(
                            group, socket, generation, reason
                        )
                with self._lock:
                    if self._socket_failure_callback_pending.get(group) == (
                        socket, generation, reason
                    ):
                        self._socket_failure_callback_pending.pop(group, None)
            except Exception as exc:
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=str(exc),
                    context={"event": "socket_failure_callback_handoff", "group": f"{group.mode}:{group.shard}"},
                )
                app_logger.warning(
                    "Common feed socket failure handoff deferred group=%s generation=%s: %s",
                    group, generation, exc,
                )

    def _recovery_loop(self) -> None:
        # Subscription changes intentionally remain pending during a shared
        # broker cooldown. Reconcile once when that cooldown expires so the
        # remembered socket-token set catches up without sending broker calls
        # while Angel is rate-limiting us. Transient recovery errors use
        # bounded exponential backoff to avoid reconnect storms.
        cooldown_was_active = False
        retry_delay = max(0.1, float(self._recovery_interval_seconds))
        retry_delay_cap = max(retry_delay, float(self._recovery_backoff_max_seconds))
        while True:
            if self._recovery_stop.is_set():
                return
            # Integrity-fault handoffs originate on the SDK callback thread and
            # should be serviced promptly, without waiting for the normal
            # five-second polling interval. Keep the ordinary idle cadence.
            with self._lock:
                # Clear while holding the same state lock used by callback
                # enqueue. A concurrent enqueue after this point sets the event
                # and cannot be lost between the pending check and wait. Shutdown
                # sets the stop event outside this lock, so check both before and
                # after clear: otherwise close() can set/wake just before clear()
                # and have that wakeup erased, delaying supervisor exit by a full
                # polling interval.
                if self._closed or self._recovery_stop.is_set():
                    return
                self._recovery_wakeup.clear()
                if self._closed or self._recovery_stop.is_set():
                    return
                has_urgent_integrity_fault = bool(self._callback_integrity_fault_pending)
                has_urgent_socket_failure = bool(self._socket_failure_callback_pending)
                # Do not spin on late operations still fenced by retirement or
                # broker cooldown. Respect supervisor error backoff as well.
                has_ready_late_operation = (
                    bool(self._late_operation_reconcile_pending)
                    and retry_delay <= max(0.1, float(self._recovery_interval_seconds))
                    and bool(self._ready_late_operation_reconciles_locked())
                )
                has_unconnected_intent = bool(self.registry.subscriptions()) and not self._sockets
            if has_urgent_integrity_fault or has_urgent_socket_failure or has_ready_late_operation:
                wait_for = min(retry_delay, 0.1)
            else:
                wait_for = retry_delay
                if has_unconnected_intent and self._group_reconnect.enabled:
                    try:
                        session_decision = _nse_session_decision()
                    except Exception:
                        session_decision = None
                    if session_decision is not None and not session_decision.is_open:
                        closed_wait = max(wait_for, float(self._closed_market_recovery_interval_seconds))
                        if session_decision.next_open_ns is not None:
                            until_open = max(1.0, (session_decision.next_open_ns - time.time_ns()) / 1_000_000_000 + 1.0)
                            closed_wait = min(closed_wait, until_open)
                        wait_for = closed_wait
                    # When auth is already OPEN, reconcile only when its
                    # deadline/session boundary permits a probe. No long sleep
                    # under the shared admission lock, no new placeholders.
                    auth_wait = self._auth_connect_cooldown_remaining()
                    if auth_wait > 0:
                        # Never extend supervisor sleep: retirement/cleanup
                        # phases still need their ordinary cadence. The
                        # missing-group admission fence prevents socket churn.
                        wait_for = max(0.1, min(wait_for, auth_wait))
            self._recovery_wakeup.wait(wait_for)
            if self._recovery_stop.is_set():
                return
            with self._lock:
                if self._closed:
                    return
                has_intent = bool(self.registry.subscriptions())
                has_pending_failure_transports = bool(self._failure_recovery_pending_transports)
                has_pending_retirement_watchers = bool(self._retired_transport_watch_pending)
                has_pending_retirement_closes = bool(self._retired_transport_close_pending)
                has_pending_callback_retirements = bool(self._callback_retirement_start_pending)
                has_pending_callback_watchers = bool(self._callback_retirement_watch_pending)
                has_pending_integrity_faults = bool(self._callback_integrity_fault_pending)
                has_pending_socket_failures = bool(self._socket_failure_callback_pending)
                has_pending_late_operations = bool(self._late_operation_reconcile_pending)
                has_pending_failure_versions = bool(self._failure_recovery_pending_versions)
            if not (has_intent or has_pending_failure_transports or has_pending_retirement_watchers
                    or has_pending_retirement_closes or has_pending_callback_retirements or has_pending_callback_watchers
                    or has_pending_integrity_faults or has_pending_socket_failures or has_pending_late_operations
                    or has_pending_failure_versions):
                retry_delay = max(0.1, float(self._recovery_interval_seconds))
                continue
            try:
                # Shutdown can begin while this supervisor is processing a
                # callback handoff. Stop between phases so a just-closed
                # manager does not continue scheduling retirement/reconcile
                # work or keep its daemon supervisor alive behind stale work.
                if self._recovery_stop.is_set():
                    return
                self._process_pending_socket_failure_callbacks()
                if self._recovery_stop.is_set():
                    return
                self._process_pending_callback_integrity_faults()
                if self._recovery_stop.is_set():
                    return
                self._retry_pending_retired_transport_closes()
                if self._recovery_stop.is_set():
                    return
                self._retry_pending_retired_transport_watchers()
                if self._recovery_stop.is_set():
                    return
                self._retry_pending_callback_retirements()
                if self._recovery_stop.is_set():
                    return
                self._retry_pending_callback_retirement_watchers()
                if self._recovery_stop.is_set():
                    return
                self._retry_pending_failure_transport_closes()
                if self._recovery_stop.is_set():
                    return
                # Before/after the regular session, tick silence is expected;
                # don't churn otherwise-connected sockets every 30 seconds.
                silent_timeout = (
                    self._silent_feed_timeout_seconds
                    if _is_regular_trading_window()
                    else -1.0
                )
                # A queued lifecycle handoff can exist in isolated/manual
                # manager states without any registry subscriptions. Retry its
                # exact pending task above, but do not let the periodic socket
                # sweep interpret those intentionally installed test/transition
                # sockets as obsolete desired state and retire their adapters.
                if has_intent or has_pending_failure_transports:
                    self.recover_disconnected(
                        min_age_seconds=0.0,
                        silent_age_seconds=silent_timeout,
                    )
                cooldown_remaining = self._broker_cooldown_remaining()
                with self._lock:
                    now = time.monotonic()
                    pending_failures_to_ack = {
                        group: version
                        for group, version in self._failure_recovery_pending_versions.items()
                        if not self._recovery_group_fenced_locked(group, now)
                    }
                    has_pending_failures = bool(pending_failures_to_ack)
                    late_operations_to_ack = self._ready_late_operation_reconciles_locked()
                if cooldown_remaining > 0.0:
                    cooldown_was_active = True
                elif cooldown_was_active or has_pending_failures or late_operations_to_ack:
                    # A disconnected-socket pass alone is not a full desired-state
                    # reconcile. Pending coalesced failures must survive until the
                    # registry reconcile actually succeeds (or cooldown permits it).
                    # A callback may add new failures while reconcile is running;
                    # acknowledge only the groups included in this pass's snapshot.
                    self._reconcile()
                    cooldown_was_active = False
                    with self._lock:
                        for pending_group, pending_version in pending_failures_to_ack.items():
                            # Reconcile can return normally while a failed shard
                            # remains fenced behind a tracked retirement. Do not
                            # acknowledge the pending generation prematurely.
                            if (self._broker_cooldown_remaining() > 0.0
                                    or self._recovery_group_fenced_locked(pending_group, time.monotonic())):
                                continue
                            self._acknowledge_pending_failure_locked(pending_group, pending_version)
                        ready_after = self._ready_late_operation_reconciles_locked()
                        for group, sequence in late_operations_to_ack.items():
                            if ready_after.get(group) == sequence:
                                self._late_operation_reconcile_pending.pop(group, None)
                retry_delay = max(0.1, float(self._recovery_interval_seconds))
                with self._lock:
                    self._recovery_backoff_current_seconds = retry_delay
                    self._recovery_backoff_resets += 1
            except Exception as exc:
                safe_error = _safe_connect_error_text(exc)
                with self._lock:
                    if self._closed:
                        return
                    self._recovery_backoff_errors += 1
                    retry_delay = min(retry_delay * 2.0, retry_delay_cap)
                    self._recovery_backoff_current_seconds = retry_delay
                    self._recovery_backoff_last_error = f"{type(exc).__name__}: {safe_error}"[:240]
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=safe_error,
                    context={"event": "automatic_recovery", "retry_delay_seconds": retry_delay},
                )
                app_logger.warning(
                    "Common feed automatic recovery failed; retrying in %.1fs: %s", retry_delay, safe_error
                )

    def recover_disconnected(
        self,
        *,
        min_age_seconds: float = 10.0,
        silent_age_seconds: float | None = None,
    ) -> int:
        """Serialize recovery against reconciliation so concurrent passes cannot race."""
        with self._reconcile_lock:
            with self._lock:
                if self._closed:
                    return 0
            return self._recover_disconnected_serialized(
                min_age_seconds=min_age_seconds,
                silent_age_seconds=silent_age_seconds,
            )

    def _recover_disconnected_serialized(
        self,
        *,
        min_age_seconds: float = 10.0,
        silent_age_seconds: float | None = None,
    ) -> int:
        """Replace stale/disconnected or connected-but-silent broker sockets."""
        now = time.monotonic()
        stale: list[tuple[SocketGroup, Any, set[tuple[int, str]], float]] = []
        with self._lock:
            for group, socket in self._sockets.items():
                connected = bool(getattr(socket, "connected", False))
                connecting = bool(getattr(socket, "connecting", False))
                created_at = self._socket_created_at.get(group, now)
                age = now - created_at
                # A normal async handshake gets a grace period, but a socket
                # that remains "connecting" beyond the deadline is wedged.
                # Replace it so the supervisor can retry with fresh auth/socket.
                current_generation = self._socket_generation.get(group)
                connect_pending = (
                    group in self._connect_pending_generation
                    and self._connect_pending_generation[group] == current_generation
                )
                connect_timeout = self._pending_connect_timeout_locked(group, current_generation)
                if (connecting and age < max(1.0, self._connect_timeout_seconds)) or (
                    connect_pending and age < connect_timeout
                ):
                    continue
                if age < max(1.0, float(min_age_seconds)):
                    continue
                tokens = set(self._socket_tokens.get(group, set()))
                if not tokens:
                    continue
                if connected and not connecting:
                    timeout = self._silent_feed_timeout_seconds if silent_age_seconds is None else silent_age_seconds
                    if timeout < 0:
                        continue
                    # A connected socket that is still receiving frames must not be
                    # recycled merely because the broker is replaying an old quote.
                    # Exchange timestamps remain the authoritative data-freshness
                    # signal for consumers (and are exposed in diagnostics), but
                    # transport recovery is triggered by per-exchange frame silence.
                    # This separates "socket is alive" from "market data is fresh"
                    # and prevents stale-replay reconnect loops during market hours.
                    group_exchange_types = {
                        exchange_type for exchange_type, _ in self._socket_tokens.get(group, set())
                    }
                    primary_exchange_types = group_exchange_types.intersection({1, 2})
                    primary_exchange_silent = age >= float(timeout) and any(
                        now - self._transport_activity_locked(
                            group, exchange_type, created_at if self._async_callback_dispatch else 0.0
                        ) >= float(timeout)
                        for exchange_type in primary_exchange_types
                    )
                    last_transport_activity_at = self._transport_activity_locked(group, None, created_at)
                    transport_silent = now - last_transport_activity_at >= float(timeout)
                    # For NSE/NFO groups, require silence on a primary exchange;
                    # frames from another exchange cannot mask a dead subscription.
                    if primary_exchange_types:
                        if not primary_exchange_silent:
                            continue
                    elif not transport_silent:
                        continue
                stale.append((group, socket, tokens, created_at))

            # A partial reconcile can successfully create/store one shard and
            # fail while creating a later shard. The registry still contains
            # the full subscription intent, so detect missing shards explicitly
            # and let the next recovery cycle retry them.
            # Mirror _reconcile() exactly: sockets are sharded per mode
            # after exchange/token pairs are globally sorted for that mode.
            pairs_by_mode: dict[int, set[tuple[int, str]]] = defaultdict(set)
            for sub in self.registry.subscriptions():
                # Registry snapshots may be observed while reconciliation is
                # recovering from a partial mutation. Ignore malformed entries
                # rather than letting diagnostics crash the recovery supervisor.
                mode = getattr(sub, "mode", None)
                key = getattr(sub, "key", None)
                token = str(getattr(key, "token", "") or "").strip()
                if mode is None or key is None or not token:
                    continue
                try:
                    exchange_type = self._resolve_exchange_type(key)
                except (TypeError, ValueError, AttributeError):
                    continue
                pairs_by_mode[mode].add((exchange_type, token))
            expected_socket_groups: set[SocketGroup] = set()
            expected_assignments = self._build_shard_assignments(
                pairs_by_mode, self._preferred_socket_pairs(),
            )
            for mode, assignments in expected_assignments.items():
                expected_socket_groups.update(
                    SocketGroup(mode=mode, shard=shard_index)
                    for shard_index in assignments.values()
                )
            # Compare both physical groups and the instrument-to-lane plan.
            # A descriptor's expiry/underlying classification can change while
            # the same three groups remain present; group-count-only recovery
            # would otherwise leave tokens routed on their former lanes.
            assignments_changed = expected_assignments != self._shard_assignments
            missing_groups = (
                set(self._sockets) != expected_socket_groups or assignments_changed
            )
            # Avoid repeatedly counting a missing shard whose own retired
            # generation still owns that shard. Retirements on sibling shards
            # are not a reason to suppress this recovery pass; _reconcile()
            # applies the global capacity guard before admitting another session.
            retired_group_names = {
                record.get("group") for record in self._retired_transports.values()
            }
            missing_required_groups = expected_socket_groups - set(self._sockets)
            # A blocked callback fences only its own shard. Do not count or
            # attempt repeated recoveries if every missing shard is fenced,
            # but let any other missing shard make progress.
            missing_group_retirement_pending = bool(missing_required_groups) and all(
                f"{group.mode}:{group.shard}" in retired_group_names
                or self._has_callback_retirement_for_group_locked(group)
                for group in missing_required_groups
            )

            # Missing groups in local cooldown must not inflate recovery counts
            # or repeatedly run a full reconcile. Assignment changes and healthy
            # sibling repair are still allowed to make progress.
            if (not stale and not assignments_changed and missing_required_groups
                    and expected_socket_groups.issuperset(self._sockets)
                    and all((self._group_reconnect.enabled and self._broker_cooldown_remaining() > 0.0)
                            or self._recovery_group_fenced_locked(g, now)
                            for g in missing_required_groups)):
                return 0
            for group, _, _, _ in stale:
                generation = self._socket_generation_counter.get(group)
                self._group_reconnect.failed(group, generation, now, "STALE_TRANSPORT_RECOVERY")
                if generation is not None:
                    self._retirement_handoff_pending.add(
                        (f"{group.mode}:{group.shard}", generation)
                    )
                self._sockets.pop(group, None)
                self._socket_tokens.pop(group, None)
                self._socket_created_at.pop(group, None)
                self._last_data_at.pop(group, None)
                self._last_raw_frame_at_by_group.pop(group, None)
                self._last_successful_route_at.pop(group, None)
                self._last_successful_delivery_at.pop(group, None)
                self._retire_callback_adapter_locked(group)
                self._socket_generation.pop(group, None)
        if not stale and not missing_groups:
            return 0
        if not stale and missing_groups and missing_group_retirement_pending:
            return 0

        with self._lock:
            self._recovery_attempts += 1
            self._last_recovery_at = time.time()

        for stale_group, socket, _, _ in stale:
            self._close_socket_tracked(
                socket, group=stale_group,
                generation=self._socket_generation_counter.get(stale_group),
                reason="stale_recovery",
                on_finished=lambda retired_group=stale_group, retired_generation=self._socket_generation_counter.get(stale_group): self._reconcile_after_retirement(retired_group, retired_generation),
            )
        # Shutdown may publish its fence while this recovery pass is retiring
        # stale transports. Retirement is still required, but a recovery pass
        # must not attempt desired-state reconciliation after admission closes.
        with self._lock:
            if self._closed:
                return len(stale)
        try:
            self._reconcile()
        except Exception:
            # Reconcile can fail transiently (broker auth/network/session limits).
            # Do not restore the closed stale socket: _reconcile() must see the
            # group as absent so the next recovery cycle can create a fresh
            # broker session. Preserve only the subscription intent.
            raise
        return len(stale)

    @staticmethod
    def _group_subscriptions(pairs: set[tuple[int, str]]) -> dict[int, list[str]]:
        result: dict[int, list[str]] = defaultdict(list)
        for exchange_type, token in sorted(pairs):
            result[exchange_type].append(token)
        return dict(result)

    @staticmethod
    def _by_exchange(pairs: set[tuple[int, str]]) -> dict[int, list[str]]:
        grouped: dict[int, list[str]] = defaultdict(list)
        for exchange_type, token in sorted(pairs):
            grouped[exchange_type].append(token)
        return dict(grouped)

    @classmethod
    def _subscribe_pairs(cls, socket: Any, mode: int, pairs: set[tuple[int, str]]) -> None:
        socket.subscribe_groups(cls._by_exchange(pairs), mode=mode)

    @classmethod
    def _unsubscribe_pairs(cls, socket: Any, mode: int, pairs: set[tuple[int, str]]) -> None:
        socket.unsubscribe_groups(cls._by_exchange(pairs))

    def _callback_retirement_key(self, group: SocketGroup, generation: int) -> str:
        return f"{group.mode}:{group.shard}:{generation}"

    def _has_callback_retirement_for_group_locked(self, group: SocketGroup) -> bool:
        """Per-shard callback ownership fence, including the stop handoff."""
        self._reap_callback_retirements_locked()
        return any(
            record["group"] == group
            for records in (self._callback_retirement_start_pending,
                            self._callback_retirement_inflight,
                            self._callback_retirement_watch_pending)
            for record in records.values()
        )

    def _schedule_callback_adapter_retirement(
        self, adapter: AngelShardCallbackAdapter, group: SocketGroup, generation: int
    ) -> None:
        """Own the retirement before starting a bounded stop worker."""
        key = self._callback_retirement_key(group, generation)
        record = {"adapter": adapter, "group": group, "generation": generation, "starting": False}

        def _retire() -> None:
            try:
                self._stop_retired_callback_adapter(adapter, group, generation)
            except Exception as exc:
                # Preserve ownership if an unexpected stop error prevented the
                # normal timeout handoff. The supervisor may retry this adapter.
                with self._lock:
                    self._callback_retirement_start_pending[key] = record
                app_logger.error(
                    "Callback retirement failed group={} generation={} error={}",
                    f"{group.mode}:{group.shard}", generation, type(exc).__name__,
                )
            finally:
                with self._lock:
                    self._callback_retirement_inflight.pop(key, None)
                self._recovery_wakeup.set()

        with self._lock:
            if key in self._callback_retirement_inflight or key in self._callback_retirement_watch_pending:
                return
            self._callback_retirement_inflight[key] = record
            self._callback_retirement_start_pending.pop(key, None)
            try:
                worker = Thread(
                    target=_retire,
                    name=f"angel-callback-retire-{group.mode}-{group.shard}-{generation}",
                    daemon=True,
                )
                worker.start()
            except Exception as exc:
                self._callback_retirement_inflight.pop(key, None)
                self._callback_retirement_start_pending[key] = record
                runtime_diagnostics.record(
                    component="Common Market Feed", error_type=type(exc).__name__,
                    message="callback retirement worker start failed",
                    context={"event": "callback_retirement_worker_start", "group": f"{group.mode}:{group.shard}", "generation": generation},
                )
                app_logger.warning(
                    "Callback retirement worker could not start; supervisor will retry group={} generation={}",
                    f"{group.mode}:{group.shard}", generation,
                )
        self._ensure_recovery_supervisor()

    def _retry_pending_callback_retirements(self) -> None:
        """Retry callback stop workers whose start or stop was rejected."""
        with self._lock:
            pending = list(self._callback_retirement_start_pending.values())
        for record in pending:
            with self._lock:
                key = self._callback_retirement_key(record["group"], record["generation"])
                if self._callback_retirement_start_pending.get(key) is not record:
                    continue
                self._schedule_callback_adapter_retirement(
                    record["adapter"], record["group"], record["generation"]
                )

    def _install_callback_adapter(self, group: SocketGroup, generation: int) -> None:
        """Create one worker/queue for the exact socket generation when opted in."""
        if not self._async_callback_dispatch:
            return
        adapter = AngelShardCallbackAdapter(capacity=self._callback_dispatch_capacity)
        adapter.activate_generation(generation)
        adapter.start()
        with self._lock:
            if self._closed or self._socket_generation.get(group) != generation or group not in self._sockets:
                retire, previous = True, None
            else:
                previous = self._callback_adapters.get(group)
                self._callback_adapters[group] = (generation, adapter)
                retire = False
        if retire:
            self._schedule_callback_adapter_retirement(adapter, group, generation)
        elif previous is not None:
            old_generation, old_adapter = previous
            self._schedule_callback_adapter_retirement(old_adapter, group, old_generation)

    def _retire_callback_adapter_locked(self, group: SocketGroup) -> None:
        """Remove an adapter while holding the manager lock; never join its worker here."""
        entry = self._callback_adapters.pop(group, None)
        if entry is None:
            return
        generation, adapter = entry
        adapter_state = adapter.snapshot()
        if adapter_state.get("integrity_fault") or adapter_state.get("delivery_status") == "DEGRADED":
            key = f"{group.mode}:{group.shard}"
            self._callback_dispatch_retired_faults[key] = {
                **adapter_state,
                "generation": generation,
            }
            while len(self._callback_dispatch_retired_faults) > 12:
                self._callback_dispatch_retired_faults.pop(next(iter(self._callback_dispatch_retired_faults)))
        self._schedule_callback_adapter_retirement(adapter, group, generation)

    def _start_callback_worker_watcher(
        self, worker: Thread, key: str, group: SocketGroup, generation: int
    ) -> None:
        """Track without allocating a thread that joins an unbounded callback."""
        with self._lock:
            self._callback_retirement_watch_pending[key] = {
                "worker": worker, "group": group, "generation": generation,
            }
        self._recovery_wakeup.set()
        self._ensure_recovery_supervisor()

    def _reap_callback_retirements_locked(self) -> None:
        """Poll worker completion; never join or run a callback under this lock."""
        for key, record in tuple(self._callback_retirement_watch_pending.items()):
            if not record["worker"].is_alive():
                self._callback_retirement_watch_pending.pop(key, None)
                self._retired_callback_workers.pop(key, None)

    def _retry_pending_callback_retirement_watchers(self) -> None:
        """Reap from the existing supervisor, including shutdown retries."""
        with self._lock:
            self._reap_callback_retirements_locked()

    def _stop_retired_callback_adapter(
        self,
        adapter: AngelShardCallbackAdapter,
        group: SocketGroup,
        generation: int,
        *,
        timeout_seconds: float = 1.0,
    ) -> None:
        try:
            # The callback adapter rejects zero-length waits; retain a tiny
            # positive attempt even when the shared budget is exhausted.
            adapter.stop(timeout=max(0.001, timeout_seconds), drain=False)
            # A self-stop cannot join its own callback. It still owns the
            # worker until actual exit; track it just like a timed-out stop.
            worker = getattr(adapter, "_thread", None)
            if isinstance(worker, _THREAD_TYPE) and worker.is_alive():
                raise TimeoutError("callback worker still owns its execution")
        except TimeoutError:
            worker = getattr(adapter, "_thread", None)
            key = self._callback_retirement_key(group, generation)
            # Capture only bounded source locations, never locals or tick/auth
            # payloads. This identifies the blocking call before a restart.
            frame = sys._current_frames().get(worker.ident) if isinstance(worker, _THREAD_TYPE) else None
            stack = []
            if frame is not None:
                for _ in range(12):
                    if frame is None:
                        break
                    stack.append({
                        "file": frame.f_code.co_filename.rsplit("/", 1)[-1],
                        "line": frame.f_lineno,
                        "function": frame.f_code.co_name,
                    })
                    frame = frame.f_back
            with self._lock:
                self._retired_callback_workers[key] = {
                    "group": f"{group.mode}:{group.shard}",
                    "generation": generation,
                    "worker_name": worker.name if isinstance(worker, Thread) else None,
                    "worker_ident": worker.ident if isinstance(worker, Thread) else None,
                    "worker_alive": bool(isinstance(worker, Thread) and worker.is_alive()),
                    "retired_at": time.time(),
                    "blocked_stack": stack,
                }
            app_logger.warning(
                "Angel callback worker did not stop within retirement budget group={} generation={}",
                f"{group.mode}:{group.shard}", generation,
            )
            if stack:
                app_logger.warning("Retired callback stack group={} generation={} locations={}",
                                   f"{group.mode}:{group.shard}", generation, stack)
            if isinstance(worker, Thread) and worker.is_alive():
                self._start_callback_worker_watcher(worker, key, group, generation)
            else:
                with self._lock:
                    self._retired_callback_workers.pop(key, None)

    def _dispatch_transport_data(self, group: SocketGroup, socket: Any, message: Any, generation: int) -> None:
        """Keep SDK callback work bounded; optional adapter runs routing/consumers off-thread."""
        # Immutable local ingress provenance is stamped on the SDK callback,
        # before manager-lock contention, payload detachment or queue wait.
        # Do not let a congested adapter manufacture a fresh receipt timestamp.
        ingress_clocks = (time.monotonic_ns(), time.time_ns())
        if not self._async_callback_dispatch:
            self._on_data(group, message, generation, ingress_clocks)
            return
        with self._lock:
            entry = self._callback_adapters.get(group)
            current = (not self._closed and self._sockets.get(group) is socket
                       and self._socket_generation.get(group) == generation
                       and entry is not None and entry[0] == generation)
            if current:
                self._record_async_ingress_locked(group, generation, message)
        if not current:
            return
        adapter = entry[1]
        accepted = adapter.publish(
            generation=generation,
            invocations=(CallbackInvocation(
                callback=lambda payload: self._on_data(group, payload, generation, ingress_clocks),
                payload=message, callback_kind="market_data",
            ),),
        )
        if not accepted and adapter.snapshot().get("integrity_fault"):
            # Keep the SDK callback bounded: hand off integrity-fault recovery to
            # the manager-owned supervisor instead of spawning an unmanaged worker.
            with self._lock:
                if (not self._closed and self._sockets.get(group) is socket
                        and self._socket_generation.get(group) == generation):
                    self._callback_integrity_fault_pending[group] = (socket, generation)
            self._recovery_wakeup.set()
            self._ensure_recovery_supervisor()

    def _record_async_ingress_locked(self, group: SocketGroup, generation: int, message: Any) -> None:
        """Record SDK arrival, not the later worker dequeue time."""
        now = time.monotonic()
        self._async_ingress_by_group[group] = (generation, now)
        if not isinstance(message, dict):
            return
        token = str(message.get("token") or message.get("symboltoken") or "").strip()
        if not token:
            return
        raw = message.get("exchange_type")
        if raw is None:
            raw = message.get("exchangeType")
        if raw is None:
            # Same unambiguous mode-wide token identity rule as routing.
            exchanges = {
                exchange for candidate, routes in self._route_index.items()
                if candidate.mode == group.mode
                for (exchange, route_token) in routes if route_token == token
            }
            if len(exchanges) != 1:
                return
            exchange = next(iter(exchanges))
        else:
            try:
                if isinstance(raw, bool):
                    return
                numeric = float(raw)
                if not isfinite(numeric) or not numeric.is_integer() or numeric <= 0:
                    return
                exchange = int(numeric)
            except (TypeError, ValueError, OverflowError):
                return
        # Unsubscribed instruments must not make a required exchange look live.
        if (exchange, token) in self._socket_tokens.get(group, set()):
            self._async_ingress_by_exchange[(group, exchange)] = (generation, now)

    def _transport_activity_locked(self, group: SocketGroup, exchange: int | None, default: float) -> float:
        if not self._async_callback_dispatch:
            if exchange is None:
                return self._last_raw_frame_at_by_group.get(group, default)
            return self._last_raw_frame_at_by_exchange_type.get((group, exchange), default)
        entry = (self._async_ingress_by_group.get(group) if exchange is None
                 else self._async_ingress_by_exchange.get((group, exchange)))
        if entry is None or entry[0] != self._socket_generation.get(group):
            return default
        return entry[1]

    def _is_current_data_generation(self, group: SocketGroup, generation: int | None) -> bool:
        """Fence deferred work from a socket generation that has since retired."""
        with self._lock:
            return (
                group in self._sockets
                and (generation is None or self._socket_generation.get(group) == generation)
            )

    def _on_data(self, group: SocketGroup, message: Any, generation: int | None = None,
                 ingress_clocks: tuple[int, int] | None = None) -> None:
        received_monotonic_ns, received_wall_ns = (
            ingress_clocks if ingress_clocks is not None else (time.monotonic_ns(), time.time_ns())
        )
        with self._lock:
            # Direct/internal callers may omit a generation. Bind them to the
            # socket generation observed at entry so a callback that triggers
            # recovery cannot keep fanning out to later consumers on a new socket.
            if group not in self._sockets:
                return
            current_generation = self._socket_generation.get(group)
            if generation is None:
                generation = current_generation
            elif current_generation != generation:
                # Reject callbacks from an older socket after recovery has
                # replaced or removed that group. Never inflate orphan telemetry.
                return
            if generation is None:
                return
            self._raw_frames_received += 1
            # These liveness counters track processing progress. The record
            # carries separately captured actual SDK ingress clocks.
            frame_at = time.monotonic()
            self._last_raw_frame_at = frame_at
            self._last_raw_frame_at_by_group[group] = frame_at
            if not isinstance(message, dict):
                self._invalid_frame_types += 1
                return

            token = str(message.get("token") or message.get("symboltoken") or "").strip()
            if not token:
                self._missing_token_frames += 1
                return

            exchange_type_raw = message.get("exchange_type")
            if exchange_type_raw is None:
                exchange_type_raw = message.get("exchangeType")
            exchange_type = None
            if exchange_type_raw is not None:
                try:
                    if isinstance(exchange_type_raw, bool):
                        raise ValueError("exchange_type must be an integer, not bool")
                    numeric_exchange_type = float(exchange_type_raw)
                    if not isfinite(numeric_exchange_type) or not numeric_exchange_type.is_integer():
                        raise ValueError("exchange_type must be a finite integer")
                    exchange_type = int(numeric_exchange_type)
                    if exchange_type <= 0:
                        raise ValueError("exchange_type must be positive")
                except (TypeError, ValueError, OverflowError):
                    self._invalid_exchange_type_frames += 1
                    return

            if exchange_type is not None:
                # Explicit broker exchange identity is transport activity,
                # even when token routing fails. Delivery clocks stay separate.
                self._last_raw_frame_at_by_exchange_type[(group, exchange_type)] = frame_at
                self._raw_frames_by_instrument[f"{group.mode}:{exchange_type}:{token}"] += 1
            else:
                self._raw_frames_by_instrument[f"{group.mode}:unknown:{token}"] += 1
            socket_instrument_key = (
                f"{group.mode}:{group.shard}:{exchange_type}:{token}"
                if exchange_type is not None
                else f"{group.mode}:{group.shard}:unknown:{token}"
            )
            self._raw_frames_by_socket_instrument[socket_instrument_key] += 1
            routes = self._route_index.get(group, {})
            if exchange_type is not None:
                matching = tuple(routes.get((exchange_type, token), ()))
                if not matching and any(route_token == token for _, route_token in routes):
                    self._exchange_mismatch_frames += 1
            else:
                self._missing_exchange_type_frames += 1
                # Token-only fallback must be unambiguous across every shard
                # and exchange group for this subscription mode. Exchange types
                # are partitioned into separate groups, so a local-shard check
                # can silently misroute a duplicate token from another exchange.
                # Other modes are intentionally excluded: the callback's socket
                # group already identifies the subscription mode.
                token_routes = tuple(
                    item
                    for candidate_group, group_routes in self._route_index.items()
                    if candidate_group.mode == group.mode
                    for (route_exchange, route_token), items in group_routes.items()
                    if route_token == token
                    for item in items
                )
                # A token alone is not globally unique across exchanges. Route it
                # only when every matching subscription resolves to one exchange.
                exchanges = {
                    self._resolve_exchange_type(key) for _, key in token_routes
                }
                if len(exchanges) > 1:
                    self._ambiguous_token_frames += 1
                    matching = ()
                elif len(exchanges) == 1:
                    exchange_type = next(iter(exchanges))
                    # Global uniqueness does not authorize another shard's
                    # callback. Require membership in the originating group.
                    matching = tuple(routes.get((exchange_type, token), ()))
                    if not matching:
                        self._wrong_group_token_frames += 1
                    else:
                        self._last_raw_frame_at_by_exchange_type[(group, exchange_type)] = frame_at
                else:
                    matching = ()
            if not matching:
                self._unmatched_frames += 1
            # Registry route membership is set-backed. Normalize callback order
            # so fan-out is deterministic across processes and a generation fence
            # always has the same owner boundary to protect.
            if len(matching) > 1:
                matching = tuple(sorted(matching, key=lambda item: item[0]))
            raw_callbacks_by_identity: dict[int, tuple[Callable[..., Any], list[str]]] = {}
            callbacks_by_key: dict[InstrumentKey, list[tuple[str, Callable[..., Any]]]] = defaultdict(list)
            observers_by_key: dict[InstrumentKey, list[tuple[str, Callable[..., Any]]]] = defaultdict(list)
            matching_keys: dict[InstrumentKey, None] = {}
            for name, key in matching:
                matching_keys[key] = None
                callback = self._callbacks.get(name)
                normalized = self._record_callbacks.get(name)
                observer = self._record_observers.get(name)
                if callback is not None:
                    entry = raw_callbacks_by_identity.get(id(callback))
                    if entry is None:
                        raw_callbacks_by_identity[id(callback)] = (callback, [name])
                    else:
                        entry[1].append(name)
                if normalized is not None:
                    callbacks_by_key[key].append((name, normalized))
                if observer is not None:
                    observers_by_key[key].append((name, observer))
                if callback is None and normalized is None and observer is None:
                    self._missing_callback_routes += 1
            if matching:
                self._ticks_received += 1
                self._last_successful_route_at[group] = time.monotonic()
                routed_exchange_type = (
                    exchange_type
                    if exchange_type is not None
                    else self._resolve_exchange_type(matching[0][1])
                )
                self._ticks_by_exchange[str(routed_exchange_type)] += 1
        for callback, callback_consumers in raw_callbacks_by_identity.values():
            if not self._is_current_data_generation(group, generation):
                return
            with self._lock:
                if group not in self._sockets or (generation is not None and self._socket_generation.get(group) != generation):
                    return
                self._raw_callback_attempts += 1
            try:
                self._invoke_consumer_callback(tuple(callback_consumers), "raw", callback, message)
                with self._lock:
                    if group not in self._sockets or (generation is not None and self._socket_generation.get(group) != generation):
                        continue
                    self._raw_callback_successes += 1
                    self._last_data_at[group] = time.monotonic()
                    self._last_successful_delivery_at[group] = self._last_data_at[group]
                    if group in self._group_reconnect.groups:
                        self._group_reconnect.delivered(group, self._socket_generation.get(group), self._last_data_at[group])
            except Exception as exc:
                with self._lock:
                    self._delivery_errors += 1
                    self._last_delivery_error = f"{type(exc).__name__}: {exc}"
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type="CallbackDeliveryError",
                    message="Raw market-data consumer callback failed.",
                    context={"event": "delivery", "group": f"{group.mode}:{group.shard}", "token": token},
                )
        for key in matching_keys:
            callbacks = callbacks_by_key.get(key, ())
            if not callbacks and not observers_by_key.get(key):
                continue
            descriptor = self.registry.get(key)
            if descriptor is None:
                with self._lock:
                    self._missing_descriptor_records += 1
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type="MissingInstrumentDescriptor",
                    message="Matched WebSocket route has no registry descriptor.",
                    context={"event": "missing_descriptor", "group": f"{group.mode}:{group.shard}", "token": token, "instrument": key.value},
                )
                continue
            try:
                record = self._normalizer.normalize(descriptor, message)
                # The manager's monotonic ingress clock is captured before raw
                # consumer fan-out. Preserve it separately from the provider's
                # exchange timestamp and the normalizer's standalone fallback.
                record = replace(
                    record,
                    received_at_monotonic_ns=received_monotonic_ns,
                    received_at_wall_ns=received_wall_ns,
                    provider_session_id=(
                        f"{self._provider_process_session_id}:{group.mode}:{group.shard}:{generation}"
                    ),
                )
                # Normalize outside the manager lock, but publish only while the
                # originating socket generation is still current. This closes the
                # race where a slow normalizer from a retired socket overwrites the
                # shared latest-tick cache after its replacement has gone live.
                with self._lock:
                    if group not in self._sockets or (generation is not None and self._socket_generation.get(group) != generation):
                        continue
                    # Generic immediate-cache consumers retain the legacy
                    # source ordering rule. Only the durable shared owner can
                    # forward distinct delayed ticks; its transport still fences
                    # invalid sequence/epoch and state protects latest quotes.
                    provider_timestamped = self._has_provider_timestamp(message)
                    incoming_timestamp_ns = (
                        int(record.timestamp_ns) if record.timestamp_ns is not None else None
                    )
                    if provider_timestamped and incoming_timestamp_ns is not None:
                        previous_instrument_timestamp = self._latest_provider_timestamp_ns_by_instrument.get(key)
                        if previous_instrument_timestamp is not None and incoming_timestamp_ns < previous_instrument_timestamp:
                            if not self.ALLOW_DELAYED_PROVIDER_TIMESTAMPS:
                                continue
                            self._normalized_delayed_source_records += 1
                    # General-purpose managers publish immediately. The production
                    # Shared Index manager delegates this write to SharedIndexMarketDataState,
                    # which publishes only after its durable callback identity is committed.
                    if self.PUBLISH_SHARED_CACHE_ON_INGRESS:
                        try:
                            put_market_data_record(record)
                        except Exception as cache_exc:
                            app_logger.warning(
                                "Common feed shared-cache publish failed exchange=%s segment=%s token=%s error=%s",
                                record.instrument.exchange,
                                record.instrument.segment,
                                record.instrument.token,
                                cache_exc,
                            )
                    self._normalized_records_emitted += 1
                    if provider_timestamped and incoming_timestamp_ns is not None:
                        self._latest_provider_timestamp_ns_by_instrument[key] = max(
                            incoming_timestamp_ns,
                            self._latest_provider_timestamp_ns_by_instrument.get(key, incoming_timestamp_ns),
                        )
                    if (
                        record.timestamp_ns is None
                        or self._last_tick is None
                        or int(record.timestamp_ns) >= int(self._last_tick.get("timestamp_ns") or 0)
                    ):
                        self._last_tick = {
                            "exchange_type": exchange_type or self._resolve_exchange_type(key),
                            "exchange": record.instrument.exchange,
                            "segment": record.instrument.segment,
                            "token": record.instrument.token,
                            "symbol": record.symbol,
                            "timestamp_ns": record.timestamp_ns,
                            "ltp": record.ltp,
                            "bid": record.bid,
                            "ask": record.ask,
                        }
                    if record.timestamp_ns is not None:
                        incoming_timestamp_ns = int(record.timestamp_ns)
                        if (
                            self._latest_tick_timestamp_ns is None
                            or incoming_timestamp_ns > self._latest_tick_timestamp_ns
                        ):
                            self._latest_tick_timestamp_ns = incoming_timestamp_ns
                        incoming_exchange_type = int(
                            exchange_type or self._resolve_exchange_type(key)
                        )
                        # The normalizer deliberately falls back to local time
                        # when the provider omits timestamps. That is useful for
                        # generic consumers, but it is not proof of source freshness.
                        if provider_timestamped:
                            previous_exchange_timestamp = self._latest_tick_timestamp_ns_by_exchange_type.get(
                                incoming_exchange_type
                            )
                            if (
                                previous_exchange_timestamp is None
                                or incoming_timestamp_ns > previous_exchange_timestamp
                            ):
                                self._latest_tick_timestamp_ns_by_exchange_type[incoming_exchange_type] = incoming_timestamp_ns
                            previous_group_timestamp = self._latest_tick_timestamp_ns_by_group_exchange.get(
                                (group, incoming_exchange_type)
                            )
                            if (
                                previous_group_timestamp is None
                                or incoming_timestamp_ns > previous_group_timestamp
                            ):
                                self._latest_tick_timestamp_ns_by_group_exchange[
                                    (group, incoming_exchange_type)
                                ] = incoming_timestamp_ns
                            self._last_exchange_tick_received_at[incoming_exchange_type] = time.monotonic()
                non_delivery = False
                for callback_owner, callback in callbacks:
                    if not self._is_current_data_generation(group, generation):
                        break
                    result = self._invoke_consumer_callback((callback_owner,), "normalized", callback, record)
                    if result is NormalizedCallbackDisposition.EXACT_DUPLICATE_REJECTED:
                        with self._lock:
                            self._normalized_exact_duplicate_rejections += 1
                        # Preserve existing rejection fan-out semantics. Never
                        # count this as delivered or refresh successful-delivery liveness.
                        non_delivery = True
                        break
                    if result is NormalizedCallbackDisposition.LANE_FENCED_REJECTED:
                        # Explicit backpressure, not an unexpected callback
                        # exception. Keep loss counters without flooding the
                        # diagnostic ring on every tick of a fenced lane.
                        with self._lock:
                            self._normalized_lane_fenced_rejections += 1
                            self._normalized_delivery_errors += 1
                            self._delivery_errors += 1
                            self._last_delivery_error = "shared event lane fenced; see event transport recovery diagnostics"
                        non_delivery = True
                        break
                    if result is NormalizedCallbackDisposition.OWNER_INACTIVE_REJECTED:
                        # Lifecycle transition, not a successful enqueue or a
                        # callback exception. Do not refresh delivery liveness.
                        with self._lock:
                            self._normalized_owner_inactive_rejections += 1
                        non_delivery = True
                        break
                    if result is NormalizedCallbackDisposition.ADMISSION_REJECTED:
                        # Explicit sequence/epoch rejection, not an unexpected
                        # callback crash. Never count as delivered or refresh
                        # successful-delivery liveness.
                        with self._lock:
                            self._normalized_admission_rejections += 1
                            self._normalized_delivery_errors += 1
                            self._delivery_errors += 1
                            self._last_delivery_error = "shared event admission rejected; see sequence/epoch diagnostics"
                        non_delivery = True
                        break
                    with self._lock:
                        generation_retired = (
                            group not in self._sockets
                            or self._socket_generation.get(group) != generation
                        )
                        if not generation_retired:
                            self._normalized_records_delivered += 1
                            self._last_data_at[group] = time.monotonic()
                            self._last_successful_delivery_at[group] = self._last_data_at[group]
                            if group in self._group_reconnect.groups:
                                self._group_reconnect.delivered(group, generation, self._last_data_at[group])
                    if generation_retired:
                        # Stop the entire frame fan-out, including remaining
                        # owners and observers, once the originating socket retires.
                        return
                if non_delivery:
                    continue
                for observer_name, observer in observers_by_key.get(key, ()):
                    if not self._is_current_data_generation(group, generation):
                        return
                    with self._lock:
                        connection_current = (
                            generation is not None
                            and group in self._sockets
                            and self._socket_generation.get(group) == generation
                        )
                    try:
                        # SmartAPI's current adapter exposes transport-open but
                        # no independently verified auth acknowledgement.
                        # Fail closed so parity workers cannot accept this quote.
                        self._invoke_consumer_callback(
                            (observer_name,), "normalized_observer", observer,
                            record, group, generation or 0, False, connection_current, received_monotonic_ns,
                        )
                    except Exception as observer_error:
                        with self._lock:
                            self._delivery_errors += 1
                            self._last_delivery_error = f"observer {type(observer_error).__name__}: {observer_error}"
                        runtime_diagnostics.record(
                            component="Common Market Feed",
                            error_type=type(observer_error).__name__,
                            message=str(observer_error),
                            context={"event": "normalized_observer", "group": f"{group.mode}:{group.shard}", "token": token},
                        )
            except (TypeError, ValueError, OverflowError) as exc:
                with self._lock:
                    self._normalizer_errors += 1
                    self._last_normalizer_error = f"{type(exc).__name__}: {exc}"
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=str(exc),
                    context={"event": "normalizer", "group": f"{group.mode}:{group.shard}", "token": token},
                )
                if self._normalizer_errors <= 5 or self._normalizer_errors % 1000 == 0:
                    app_logger.warning(
                        "Common feed normalizer rejected tick group=%s token=%s error=%s count=%s",
                        group, token, exc, self._normalizer_errors,
                    )
                continue
            except Exception as exc:
                with self._lock:
                    self._delivery_errors += 1
                    self._normalized_delivery_errors += 1
                    self._last_delivery_error = f"{type(exc).__name__}: {exc}"
                runtime_diagnostics.record(
                    component="Common Market Feed",
                    error_type=type(exc).__name__,
                    message=str(exc),
                    context={"event": "normalized_delivery", "group": f"{group.mode}:{group.shard}", "token": token},
                )

    def _watch_retired_transport(
        self,
        close_worker: Thread,
        *,
        group: SocketGroup,
        generation: int | None,
        reason: str,
        on_finished: Callable[[], None] | None = None,
        retirement_key: str | None = None,
    ) -> None:
        """Expose and supervise a retired transport until its close call exits."""
        key = retirement_key or f"{group.mode}:{group.shard}:{generation if generation is not None else 'unknown'}:{reason}:{time.time_ns()}"
        with self._lock:
            # Keep the original retirement provenance and transport identity
            # across close-worker and watcher handoffs.
            record = self._retired_transports.setdefault(key, {
                "group": f"{group.mode}:{group.shard}",
                "generation": generation,
                "reason": reason,
                "retired_at": time.time(),
                "retired_at_monotonic": time.monotonic(),
            })
            record.update(
                close_worker_alive=bool(close_worker.is_alive()),
                last_observed_at=time.time(),
            )

        def _watch() -> None:
            next_stack_dump_at = time.monotonic() + 30.0
            while close_worker.is_alive():
                close_worker.join(timeout=10.0)
                alive = close_worker.is_alive()
                with self._lock:
                    record = self._retired_transports.get(key)
                    if record is not None:
                        record["close_worker_alive"] = alive
                        record["last_observed_at"] = time.time()
                if alive:
                    app_logger.error(
                        "Common feed retired transport still alive group={} generation={} reason={} "
                        "close_worker={} ident={}; replacement remains blocked",
                        f"{group.mode}:{group.shard}", generation, reason,
                        close_worker.name, close_worker.ident,
                    )
                    # A close() worker that never exits is the actual gate
                    # preventing a replacement session. Capture its Python stack
                    # so production logs identify the blocking call, without
                    # dumping thread locals (which could contain credentials).
                    now = time.monotonic()
                    if now >= next_stack_dump_at:
                        frame = sys._current_frames().get(close_worker.ident)
                        if frame is not None:
                            stack = "".join(traceback.format_stack(frame, limit=32))
                            app_logger.error(
                                "Common feed retired close-worker stack group={} generation={} "
                                "reason={} worker={}\\n{}",
                                f"{group.mode}:{group.shard}", generation, reason,
                                close_worker.name, stack,
                            )
                        next_stack_dump_at = now + 60.0
            with self._lock:
                self._retired_transports.pop(key, None)
            if on_finished is not None:
                try:
                    on_finished()
                except Exception as exc:
                    app_logger.warning(
                        "Common feed retired transport completion handler failed group=%s reason=%s: %s",
                        f"{group.mode}:{group.shard}", reason, exc,
                    )

        self._start_retired_transport_watcher(
            key=key,
            group=group,
            generation=generation,
            reason=reason,
            close_worker=close_worker,
            target=_watch,
        )

    def _start_retired_transport_watcher(
        self,
        *,
        key: str,
        group: SocketGroup,
        generation: int | None,
        reason: str,
        close_worker: Thread,
        target: Callable[[], None],
    ) -> None:
        """Start or queue the watcher that owns retired-session release."""
        watcher = Thread(
            target=target,
            name=f"common-ws-retire-watch-{group.mode}-{group.shard}",
            daemon=True,
        )
        try:
            watcher.start()
        except Exception as exc:
            with self._lock:
                self._retired_transport_watch_pending[key] = {
                    "group": group,
                    "generation": generation,
                    "reason": reason,
                    "close_worker": close_worker,
                    "target": target,
                    "starting": False,
                }
            runtime_diagnostics.record(
                component="Common Market Feed",
                error_type=type(exc).__name__,
                message=f"retired transport watcher start failed: {exc}",
                context={"event": "retired_transport_watcher_start", "group": f"{group.mode}:{group.shard}", "generation": generation},
            )
            app_logger.warning(
                "Common feed retired transport watcher could not start; supervisor will retry group=%s: %s",
                f"{group.mode}:{group.shard}", exc,
            )
            return
        with self._lock:
            self._retired_transport_watch_pending.pop(key, None)

    def _retry_pending_retired_transport_watchers(self) -> None:
        """Retry watcher creation while keeping retired socket admission fenced."""
        with self._lock:
            pending_items = [
                (key, dict(record))
                for key, record in self._retired_transport_watch_pending.items()
                if not record.get("starting")
            ]
            for key, _ in pending_items:
                current = self._retired_transport_watch_pending.get(key)
                if current is not None:
                    current["starting"] = True

        for key, record in pending_items:
            self._start_retired_transport_watcher(
                key=key,
                group=record["group"],
                generation=record["generation"],
                reason=record["reason"],
                close_worker=record["close_worker"],
                target=record["target"],
            )

    def _reconcile_after_retirement(
        self, group: SocketGroup, generation: int | None = None
    ) -> None:
        """Resume desired-state reconciliation once per retired socket generation."""
        try:
            with self._reconcile_lock:
                with self._lock:
                    if self._closed:
                        return
                    if generation is not None:
                        if self._retirement_reconciled_generation_by_group.get(group) == generation:
                            return
                        self._retirement_reconciled_generation_by_group[group] = generation
                try:
                    self._reconcile()
                except Exception:
                    if generation is not None:
                        with self._lock:
                            if self._retirement_reconciled_generation_by_group.get(group) == generation:
                                self._retirement_reconciled_generation_by_group.pop(group, None)
                    raise
        except Exception as exc:
            app_logger.warning(
                "Common feed reconcile after retired transport close failed group=%s generation=%s: %s",
                f"{group.mode}:{group.shard}", generation, exc,
            )

    def _start_retired_transport_close(
        self, key: str, record: dict[str, Any], *, wait_for_close: bool = True
    ) -> bool:
        """Start one close worker; retain the retirement fence on spawn failure."""
        try:
            worker = self._close_socket_bounded(
                record["socket"], timeout=record["timeout"] if wait_for_close else 0.0,
                group=record["group"], generation=record["generation"],
                reason=record["reason"],
            )
        except Exception as exc:
            with self._lock:
                pending = self._retired_transport_close_pending.get(key)
                if pending is not None:
                    pending["starting"] = False
                    retired = self._retired_transports.get(key)
                    if retired is not None:
                        retired["close_worker_alive"] = False
                        retired["close_start_pending"] = True
                        retired["last_observed_at"] = time.time()
            runtime_diagnostics.record(
                component="Common Market Feed", error_type=type(exc).__name__,
                message=f"retired socket close worker start failed: {exc}",
                context={"event": "retired_transport_close_start", "group": f"{record['group'].mode}:{record['group'].shard}", "generation": record["generation"]},
            )
            app_logger.warning(
                "Common feed close worker could not start; retired socket remains fenced group=%s generation=%s: %s",
                f"{record['group'].mode}:{record['group'].shard}", record["generation"], exc,
            )
            return False

        with self._lock:
            self._retired_transport_close_pending.pop(key, None)
            retired = self._retired_transports.get(key)
            if retired is not None:
                retired["close_start_pending"] = False
                retired["close_worker_alive"] = bool(worker.is_alive())
                retired["last_observed_at"] = time.time()
        record["worker"] = worker
        self._watch_retired_transport(
            worker, group=record["group"], generation=record["generation"],
            reason=record["reason"], on_finished=record["finish_once"],
            retirement_key=key,
        )
        return True

    def _retry_pending_retired_transport_closes(self, *, allow_closed: bool = False) -> None:
        """Retry close-worker creation without ever closing a socket on this thread."""
        with self._lock:
            if self._closed and not allow_closed:
                return
            pending_items = [
                (key, dict(record))
                for key, record in self._retired_transport_close_pending.items()
                if not record.get("starting")
            ]
            for key, _ in pending_items:
                current = self._retired_transport_close_pending.get(key)
                if current is not None:
                    current["starting"] = True
        for key, record in pending_items:
            # Supervisor retries (including shutdown drain) only start work.
            # Waiting on each close would serialize blocked shards and consume
            # the shutdown budget; the watcher still owns physical release.
            self._start_retired_transport_close(key, record, wait_for_close=False)

    def _close_socket_tracked(
        self,
        socket: Any,
        *,
        group: SocketGroup,
        generation: int | None,
        reason: str,
        on_finished: Callable[[], None] | None = None,
        timeout: float = 2.0,
    ) -> Thread:
        """Register retirement before waiting, so concurrent reconciles see the slot occupied."""
        key = f"{group.mode}:{group.shard}:{generation if generation is not None else 'unknown'}:{reason}:{time.time_ns()}"
        connect_identity = (group, generation) if generation is not None else None
        with self._lock:
            handoff_identity = (f"{group.mode}:{group.shard}", generation) if generation is not None else None
            if handoff_identity is not None:
                # Convert the transitional reservation into the durable retired
                # record under the same lock, so occupancy never drops to zero.
                self._retirement_handoff_pending.discard(handoff_identity)
            if connect_identity is not None and self._connect_pending_generation.get(group) == generation:
                if connect_identity in self._connect_retirement_claims:
                    # The first retirement owns close completion and its callback.
                    return Thread(name="common-ws-close-already-retired")
                self._connect_retirement_claims.add(connect_identity)
            transport_thread = getattr(socket, "_transport_thread", None)
            self._retired_transports[key] = {
                "group": f"{group.mode}:{group.shard}",
                "generation": generation,
                "reason": reason,
                "retired_at": time.time(),
                "retired_at_monotonic": time.monotonic(),
                "close_worker_alive": True,
                "transport_thread_name": getattr(transport_thread, "name", None),
                "transport_thread_ident": getattr(transport_thread, "ident", None),
                "transport_thread_alive_at_retirement": bool(
                    transport_thread is not None and transport_thread.is_alive()
                ),
                "last_observed_at": time.time(),
            }
        # Own completion exactly once across initial start and supervisor retries.
        completion_lock = Lock()
        completion_claimed = False

        def _finish_once() -> None:
            nonlocal completion_claimed
            with completion_lock:
                if completion_claimed:
                    return
                completion_claimed = True
            if on_finished is not None:
                try:
                    on_finished()
                except Exception as exc:
                    app_logger.warning(
                        "Common feed retirement completion handler failed group=%s reason=%s: %s",
                        f"{group.mode}:{group.shard}", reason, exc,
                    )

        record = {
            "socket": socket, "group": group, "generation": generation,
            "reason": reason, "timeout": timeout, "finish_once": _finish_once,
            "starting": True,
        }
        with self._lock:
            self._retired_transport_close_pending[key] = record
        if not self._start_retired_transport_close(key, record):
            # Return an inert handle for compatibility with callers that ignore
            # the worker; the supervisor owns the retained task and retry.
            return Thread(name="common-ws-close-pending")
        # The watcher is installed by _start_retired_transport_close.
        # Preserve the actual worker reference for legacy callers that inspect it.
        return record.get("worker") or Thread(name="common-ws-close-scheduled")

    @staticmethod
    def _close_socket_bounded(
        socket: Any,
        timeout: float = 2.0,
        *,
        group: SocketGroup | None = None,
        generation: int | None = None,
        reason: str = "lifecycle_cleanup",
    ) -> Thread:
        # Close remains bounded, but logs distinguish manager retirement from
        # broker callbacks and include group/generation context when available.
        app_logger.info(
            "Common feed socket close requested "
            f"group={f'{group.mode}:{group.shard}' if group is not None else 'unknown'} "
            f"generation={generation if generation is not None else 'unknown'} reason={reason}"
        )
        def _close() -> None:
            try:
                socket.close()
            except Exception as exc:
                app_logger.debug(f"Common feed socket close raised: {exc}")
            # A wrapper's close() may return after its bounded abort attempt
            # while the actual run_forever thread is still alive. The broker
            # session is not retired until that transport exits; keep this
            # tracked close worker alive so the retirement watcher continues
            # blocking replacement admission.
            transport_thread = getattr(socket, "_transport_thread", None)
            if isinstance(transport_thread, _THREAD_TYPE) and transport_thread is not current_thread():
                while transport_thread.is_alive():
                    transport_thread.join(timeout=10.0)
                return
            # Alternate wrappers may expose only a health flag. Honour it
            # conservatively when no thread handle is available.
            health = getattr(socket, "health", None)
            if isinstance(health, dict) and health.get("transport_thread_alive") is True:
                app_logger.error(
                    "Common feed close returned while transport health remains alive; "
                    "no thread handle is available to confirm retirement "
                    f"group={f'{group.mode}:{group.shard}' if group is not None else 'unknown'} "
                    f"generation={generation if generation is not None else 'unknown'}"
                )
                while True:
                    time.sleep(1.0)
                    health = getattr(socket, "health", None)
                    if not isinstance(health, dict) or health.get("transport_thread_alive") is not True:
                        break
        worker = Thread(target=_close, name="common-ws-close", daemon=True)
        # Only start failure is retryable. Once start succeeds, never queue a
        # duplicate close merely because the bounded join itself is interrupted.
        worker.start()
        if timeout <= 0:
            # Explicit start-only mode for retained retirement retries.
            # No timeout has elapsed; do not emit a false close-timeout log.
            return worker
        try:
            worker.join(timeout=max(0.1, float(timeout)))
        except Exception as exc:
            app_logger.warning(
                "Common feed close worker join failed; watcher retains retirement fence "
                f"group={f'{group.mode}:{group.shard}' if group is not None else 'unknown'}: {exc}"
            )
        if worker.is_alive():
            app_logger.error(
                "Common feed socket close timed out "
                f"group={f'{group.mode}:{group.shard}' if group is not None else 'unknown'} "
                f"generation={generation if generation is not None else 'unknown'} reason={reason}"
            )
        return worker

    def _delivery_progress_locked(self, sockets, now_mono: float) -> dict[str, dict[str, Any]]:
        """Current-generation progress only; callback success is not durable ACK."""
        def age(stamp):
            return max(0.0, now_mono - stamp) if stamp is not None else None

        progress = {}
        for group in sockets:
            generation = self._socket_generation.get(group)
            created = self._socket_created_at.get(group)
            processed = self._last_raw_frame_at_by_group.get(group)
            # The recovery watchdog seeds its raw clock at creation; this
            # is deliberately not evidence that a broker frame arrived.
            raw = processed if created is not None and processed is not None and processed > created else None
            ingress = self._async_ingress_by_group.get(group)
            if ingress is not None and generation is not None and ingress[0] == generation:
                raw = ingress[1]
            progress[f"{group.mode}:{group.shard}"] = {
                "generation": generation,
                "raw_frame_age_seconds": age(raw),
                "routed_frame_age_seconds": age(self._last_successful_route_at.get(group)),
                "callback_delivery_age_seconds": age(self._last_successful_delivery_at.get(group)),
            }
        return progress

    def _sample_socket_health(self):
        """Read transport-owned properties without holding the ingress lock.

        Socket health takes its own lock. A blocked SDK/property must not
        prevent any shard from enqueueing data. Only a sample from the same
        socket and generation may subsequently contribute to readiness.
        """
        with self._lock:
            identities = {
                group: (socket, self._socket_generation.get(group))
                for group, socket in self._sockets.items()
            }
        samples = {}
        for group, (socket, generation) in identities.items():
            try:
                health = getattr(socket, "health", {})
                health = dict(health) if isinstance(health, dict) else {}
            except Exception as exc:
                health = {"health_read_error": type(exc).__name__}
            try:
                connected = bool(getattr(socket, "connected", False))
            except Exception as exc:
                connected = False
                health["health_read_error"] = type(exc).__name__
            samples[group] = (socket, generation, connected, health)
        return samples

    def _current_socket_health_locked(self, samples, sockets):
        """Fence observations of retired transports, without re-reading SDK."""
        connected = {}
        health = {}
        for group, socket in sockets.items():
            sample = samples.get(group)
            if (sample is not None and sample[0] is socket
                    and sample[1] == self._socket_generation.get(group)):
                connected[group], health[group] = sample[2], sample[3]
            else:
                connected[group] = False
                health[group] = {
                    "connected": False,
                    "health_read_error": "SOCKET_GENERATION_CHANGED_DURING_SAMPLE",
                }
        return connected, health

    def health_snapshot(self) -> dict[str, Any]:
        """Return bounded feed health without building per-instrument diagnostic rosters.

        The full snapshot() is intentionally retained for explicit deep diagnostics.
        Dashboard/runtime-health polling needs counters, freshness and socket state,
        not token-level frame maps, descriptor lookups or callback metric copies.
        """
        samples = self._sample_socket_health()
        with self._lock:
            sockets = dict(self._sockets)
            connected, health_by_group = self._current_socket_health_locked(samples, sockets)
            subscriptions = self.registry.subscriptions()
            pairs_by_mode: dict[int, set[tuple[int, str]]] = defaultdict(set)
            consumers_by_pair = {}
            for sub in subscriptions:
                mode = getattr(sub, "mode", None)
                key = getattr(sub, "key", None)
                token = str(getattr(key, "token", "") or "").strip()
                if mode is None or key is None or not token:
                    continue
                try:
                    exchange_type = self._resolve_exchange_type(key)
                except (TypeError, ValueError, AttributeError):
                    continue
                pair = (exchange_type, token)
                pairs_by_mode[mode].add(pair)
                consumers_by_pair.setdefault((mode, pair), set()).update(getattr(sub, "consumers", ()))

            # Reuse the last successfully reconciled placement map. Recomputing
            # preferred lanes would require a descriptor lookup for every token,
            # recreating the expensive work this health-only path is designed to avoid.
            assignments = {
                mode: dict(mode_assignments)
                for mode, mode_assignments in self._shard_assignments.items()
            }
            unassigned_instruments = sum(
                len(pairs - set(assignments.get(mode, {})))
                for mode, pairs in pairs_by_mode.items()
            )
            stale_assignments = sum(
                len(set(mode_assignments) - pairs_by_mode.get(mode, set()))
                for mode, mode_assignments in assignments.items()
            )
            group_counts: dict[str, int] = {}
            group_consumers: dict[str, set[str]] = {}
            for (mode, pair), consumers in consumers_by_pair.items():
                shard = assignments.get(mode, {}).get(pair)
                if shard is not None:
                    name = f"{mode}:{shard}"
                    group_counts[name] = group_counts.get(name, 0) + 1
                    group_consumers.setdefault(name, set()).update(consumers)
            required_groups = {
                SocketGroup(mode=mode, shard=shard)
                for mode, mode_assignments in assignments.items()
                for shard in mode_assignments.values()
            }
            required_names = sorted(f"{group.mode}:{group.shard}" for group in required_groups)
            connected_groups = sorted(
                f"{group.mode}:{group.shard}"
                for group, socket in sockets.items()
                if connected[group]
            )
            disconnected_groups = sorted(
                f"{group.mode}:{group.shard}"
                for group, socket in sockets.items()
                if not connected[group]
            )
            missing_groups = sorted(
                f"{group.mode}:{group.shard}" for group in required_groups if group not in sockets
            )
            unconnected_required = sorted(
                f"{group.mode}:{group.shard}" for group in required_groups
                if group not in sockets or not connected.get(group, False)
            )

            socket_health: dict[str, dict[str, Any]] = {}
            health_fields = (
                "connected", "connecting", "stopping", "error_count", "reconnect_count",
                "consecutive_failures", "last_error", "transport_thread_alive",
                "transport_close_timed_out", "initial_subscribe_success",
                "subscription_response_state", "subscription_rejection_count",
                "ping_count", "pong_count", "last_ping_at_monotonic_ns",
                "last_pong_at_monotonic_ns", "heartbeat_state", "last_pong_age_seconds",
                "ping_interval_seconds", "ping_timeout_seconds",
            )
            for group, socket in sockets.items():
                health = health_by_group[group]
                socket_health[f"{group.mode}:{group.shard}"] = {
                    key: health[key] for key in health_fields if key in health
                }
                if "health_read_error" in health:
                    socket_health[f"{group.mode}:{group.shard}"]["health_read_error"] = health["health_read_error"]

            now_mono = time.monotonic()
            now_wall = time.time()
            return {
                "lock_contention": self._lock.snapshot(),
                "snapshot_kind": "health-lite",
                "details_omitted": [
                    "subscription_roster", "raw_frames_by_instrument",
                    "socket_token_set_mismatches", "retired_worker_details",
                ],
                "subscriptions": len(subscriptions),
                "subscription_counts_by_group": group_counts,
                "subscription_consumers_by_group": {name: sorted(owners) for name, owners in group_consumers.items()},
                "retired_transport_count": len(self._retired_transports),
                "active_instruments": len(subscriptions),
                "socket_groups": len(sockets),
                "required_socket_groups": required_names,
                "required_socket_group_count": len(required_groups),
                "routing_assignments_current": unassigned_instruments == 0 and stale_assignments == 0,
                "unassigned_instruments": unassigned_instruments,
                "stale_assignment_count": stale_assignments,
                "missing_socket_groups": missing_groups,
                "unconnected_required_groups": unconnected_required,
                "connected_groups": connected_groups,
                "disconnected_groups": disconnected_groups,
                "transport_threads_alive_groups": sorted(
                    name for name, health in socket_health.items()
                    if bool(health.get("transport_thread_alive", False))
                ),
                "transport_close_timed_out_groups": sorted(
                    name for name, health in socket_health.items()
                    if bool(health.get("transport_close_timed_out", False))
                ),
                "max_socket_sessions": self._max_sockets,
                "broker_session_accounting": {
                    "active_or_connecting": len(sockets),
                    "retired_or_closing": len(self._retired_transports),
                    "connect_retirement_handoff": max(
                        0,
                        self._broker_session_occupancy_locked()
                        - len(sockets) - len(self._retired_transports),
                    ),
                    "occupied_upper_bound": self._broker_session_occupancy_locked(),
                    "capacity_remaining": max(
                        0, self._max_sockets - self._broker_session_occupancy_locked()
                    ),
                    "capacity_guard": "ACTIVE_PLUS_CONNECTING_PLUS_RETIRED_LE_MAX",
                },
                "consumers": sorted(set(self._callbacks) | set(self._record_callbacks) | set(self._record_observers)),
                "socket_health_by_group": socket_health,
                "socket_delivery_progress_by_group": self._delivery_progress_locked(sockets, now_mono),
                "async_callback_dispatch": self._async_callback_dispatch,
                "callback_dispatch_by_group": {
                    f"{group.mode}:{group.shard}": adapter.snapshot()
                    for group, (generation, adapter) in self._callback_adapters.items()
                    if self._socket_generation.get(group) == generation
                },
                "delivery_errors": self._delivery_errors,
                "missing_callback_routes": self._missing_callback_routes,
                "missing_descriptor_records": self._missing_descriptor_records,
                "normalized_records_emitted": self._normalized_records_emitted,
                "normalized_delayed_source_records": self._normalized_delayed_source_records,
                "normalized_records_delivered": self._normalized_records_delivered,
                "raw_callback_attempts": self._raw_callback_attempts,
                "raw_callback_successes": self._raw_callback_successes,
                "missing_exchange_type_frames": self._missing_exchange_type_frames,
                "ambiguous_token_frames": self._ambiguous_token_frames,
                "normalized_delivery_errors": self._normalized_delivery_errors,
                "normalized_exact_duplicate_rejections": self._normalized_exact_duplicate_rejections,
                "normalized_lane_fenced_rejections": self._normalized_lane_fenced_rejections,
                "normalized_admission_rejections": self._normalized_admission_rejections,
                "normalized_owner_inactive_rejections": self._normalized_owner_inactive_rejections,
                "wrong_group_token_frames": self._wrong_group_token_frames,
                "last_delivery_error": self._last_delivery_error,
                "normalizer_errors": self._normalizer_errors,
                "last_normalizer_error": self._last_normalizer_error,
                "ticks_received": self._ticks_received,
                "raw_frames_received": self._raw_frames_received,
                "invalid_frame_types": self._invalid_frame_types,
                "missing_token_frames": self._missing_token_frames,
                "invalid_exchange_type_frames": self._invalid_exchange_type_frames,
                "unmatched_frames": self._unmatched_frames,
                "exchange_mismatch_frames": self._exchange_mismatch_frames,
                "last_raw_frame_age_seconds": (
                    max(0.0, now_mono - self._last_raw_frame_at)
                    if self._last_raw_frame_at is not None else None
                ),
                "last_raw_frame_age_seconds_by_group": {
                    f"{group.mode}:{group.shard}": max(0.0, now_mono - at)
                    for group, at in self._last_raw_frame_at_by_group.items()
                    if group in sockets
                },
                "last_raw_frame_age_seconds_by_exchange_group": {
                    f"{group.mode}:{group.shard}:{exchange_type}": max(0.0, now_mono - received_at)
                    for (group, exchange_type), received_at in self._last_raw_frame_at_by_exchange_type.items()
                    if group in sockets
                },
                "last_successful_route_age_seconds_by_group": {
                    f"{group.mode}:{group.shard}": max(0.0, now_mono - at)
                    for group, at in self._last_successful_route_at.items()
                    if group in sockets
                },
                "last_successful_delivery_age_seconds_by_group": {
                    f"{group.mode}:{group.shard}": (
                        None if at is None else max(0.0, now_mono - at)
                    )
                    for group, at in self._last_successful_delivery_at.items()
                    if group in sockets
                },
                "runtime_started_at": self._runtime_started_at,
                "ticks_by_exchange_type": dict(self._ticks_by_exchange),
                "last_tick": dict(self._last_tick) if self._last_tick else None,
                "latest_tick_timestamp_ns": self._latest_tick_timestamp_ns,
                "latest_tick_timestamp_ns_by_exchange_type": dict(self._latest_tick_timestamp_ns_by_exchange_type),
                "last_exchange_tick_age_seconds_by_exchange_type": {
                    str(exchange_type): max(0.0, now_wall - timestamp_ns / 1_000_000_000)
                    for exchange_type, timestamp_ns in self._latest_tick_timestamp_ns_by_exchange_type.items()
                },
                "last_exchange_tick_received_age_seconds_by_exchange_type": {
                    str(exchange_type): max(0.0, now_mono - received_at)
                    for exchange_type, received_at in self._last_exchange_tick_received_at.items()
                },
                "connect_failures": self._connect_failures,
                "auth_connect_deferred": self._auth_connect_deferred,
                "auth_connect_cooldown_remaining_seconds": round(self._auth_connect_cooldown_remaining(), 3),
                "broker_cooldown_remaining_seconds": self._broker_cooldown_remaining(),
                "last_connect_failure": dict(self._last_connect_failure) if self._last_connect_failure else None,
                "socket_failure_events": self._socket_failure_events,
                "last_socket_failure": dict(self._last_socket_failure) if self._last_socket_failure else None,
                "failure_recovery_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in self._failure_recovery_groups
                ),
                "failure_recovery_worker_active": self._failure_recovery_worker_active,
                "failure_recovery_pending_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in self._failure_recovery_pending_groups
                ),
                "failure_recovery_admission_rejections": self._failure_recovery_admission_rejections,
                "socket_reconnect_backoff": self._group_reconnect.snapshot(time.monotonic()),
                "late_operation_reconcile_pending_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in self._late_operation_reconcile_pending
                ),
                "recovery_attempts": self._recovery_attempts,
                "last_recovery_at": self._last_recovery_at,
                "recovery_backoff_current_seconds": self._recovery_backoff_current_seconds,
                "recovery_backoff_max_seconds": self._recovery_backoff_max_seconds,
                "recovery_backoff_errors": self._recovery_backoff_errors,
                "recovery_backoff_resets": self._recovery_backoff_resets,
                "recovery_backoff_last_error": self._recovery_backoff_last_error,
                "normalized_observer_authentication": {
                    "state": "NOT_VERIFIABLE",
                    "authenticated": False,
                    "evidence": "NO_BROKER_AUTH_ACKNOWLEDGEMENT",
                    "transport_open_is_authentication": False,
                    "subscription_send_is_authentication": False,
                    "authentication_acknowledgement_observed": False,
                    "parity_generation_activation_allowed": False,
                },
            }

    def snapshot(self) -> dict[str, Any]:
        samples = self._sample_socket_health()
        with self._lock:
            # Also reap after shutdown, when the recovery supervisor is stopped.
            self._reap_callback_retirements_locked()
            sockets = dict(self._sockets)
            connected, health_by_group = self._current_socket_health_locked(samples, sockets)
            # Distinguish the broker session cap from the number of groups the
            # current subscription set actually requires. A partial reconcile can
            # leave a required shard absent from _sockets, so len(sockets) alone
            # must never be used as the health denominator.
            pairs_by_mode: dict[int, set[tuple[int, str]]] = defaultdict(set)
            for sub in self.registry.subscriptions():
                mode = getattr(sub, "mode", None)
                key = getattr(sub, "key", None)
                token = str(getattr(key, "token", "") or "").strip()
                if mode is None or key is None or not token:
                    continue
                try:
                    exchange_type = self._resolve_exchange_type(key)
                except (TypeError, ValueError, AttributeError):
                    continue
                pairs_by_mode[mode].add((exchange_type, token))
            required_groups: set[SocketGroup] = set()
            required_assignments = self._build_shard_assignments(
                pairs_by_mode, self._preferred_socket_pairs(),
            )
            for mode, assignments in required_assignments.items():
                required_groups.update(
                    SocketGroup(mode=mode, shard=shard_index)
                    for shard_index in assignments.values()
                )
            # Audit desired registry token pairs against each socket's acknowledged
            # local token set. A mismatch is diagnostic evidence of partial broker
            # mutation/rollback; it never rewrites registry or transport state.
            expected_tokens_by_group: dict[SocketGroup, set[tuple[int, str]]] = defaultdict(set)
            for mode, assignments in required_assignments.items():
                for pair, shard_index in assignments.items():
                    expected_tokens_by_group[SocketGroup(mode=mode, shard=shard_index)].add(pair)
            token_set_mismatches = []
            for group in sorted(set(expected_tokens_by_group) | set(self._socket_tokens), key=lambda item: (item.mode, item.shard)):
                expected_pairs = expected_tokens_by_group.get(group, set())
                actual_pairs = self._socket_tokens.get(group, set())
                if expected_pairs != actual_pairs:
                    token_set_mismatches.append({
                        "group": f"{group.mode}:{group.shard}",
                        "missing_from_socket": sorted(expected_pairs - actual_pairs),
                        "unexpected_on_socket": sorted(actual_pairs - expected_pairs),
                    })
            socket_health_by_group: dict[str, dict[str, Any]] = {}
            for group, socket in sockets.items():
                health = health_by_group[group]
                # Expose only lifecycle diagnostics, never auth headers, tokens,
                # raw broker frames, or subscription payloads.
                socket_health_by_group[f"{group.mode}:{group.shard}"] = {
                    key: health[key]
                    for key in (
                        "connected",
                        "connecting",
                        "stopping",
                        "error_count",
                        "reconnect_count",
                        "consecutive_failures",
                        "last_error",
                        "transport_thread_alive",
                        "transport_close_timed_out",
                        "initial_subscribe_success",
                        "subscription_response_state",
                        "subscription_rejection_count",
                        "ping_count",
                        "pong_count",
                        "last_ping_at_monotonic_ns",
                        "last_pong_at_monotonic_ns",
                        "heartbeat_state",
                        "last_pong_age_seconds",
                        "ping_interval_seconds",
                        "ping_timeout_seconds",
                        "health_read_error",
                    )
                    if key in health
                }
            subscription_roster = []
            for sub in self.registry.subscriptions():
                mode = getattr(sub, "mode", None)
                key = getattr(sub, "key", None)
                token = str(getattr(key, "token", "") or "").strip()
                if mode is None or key is None or not token:
                    continue
                try:
                    exchange_type = self._resolve_exchange_type(key)
                except (TypeError, ValueError, AttributeError):
                    continue
                descriptor = self.registry.get(key)
                pair = (exchange_type, token)
                shard_index = required_assignments.get(mode, {}).get(pair)
                subscription_roster.append({
                    "consumer": sorted(sub.consumers),
                    "mode": mode,
                    "exchange": key.exchange,
                    "segment": key.segment,
                    "exchange_type": exchange_type,
                    "token": token,
                    "symbol": descriptor.symbol if descriptor else None,
                    "instrument_type": descriptor.instrument_type if descriptor else None,
                    "underlying": descriptor.underlying if descriptor else None,
                    "expiry": descriptor.expiry if descriptor else None,
                    "strike": descriptor.strike if descriptor else None,
                    "option_type": descriptor.option_type if descriptor else None,
                    "socket_group": f"{mode}:{shard_index}" if shard_index is not None else None,
                    "raw_frames": self._raw_frames_by_instrument.get(
                        f"{mode}:{exchange_type}:{token}", 0
                    ),
                })
            return {
                "subscriptions": len(self.registry.subscriptions()),
                "subscription_roster": subscription_roster,
                "consumer_callback_metrics": {
                    owner: {kind: dict(metrics) for kind, metrics in kinds.items()}
                    for owner, kinds in self._consumer_callback_metrics.items()
                },
                "raw_frames_by_instrument": dict(sorted(self._raw_frames_by_instrument.items())),
                "raw_frames_by_socket_instrument": dict(sorted(self._raw_frames_by_socket_instrument.items())),
                "active_instruments": len(self.registry.active_keys()),
                "socket_groups": len(sockets),
                "required_socket_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in required_groups
                ),
                "required_socket_group_count": len(required_groups),
                "missing_socket_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in required_groups if group not in sockets
                ),
                "socket_token_set_mismatches": token_set_mismatches,
                "socket_token_set_mismatch_basis": "registry_vs_local_tracking_only_not_broker_ack",
                "unconnected_required_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in required_groups
                    if group not in sockets or not connected.get(group, False)
                ),
                "max_socket_sessions": self._max_sockets,
                "consumers": sorted(set(self._callbacks) | set(self._record_callbacks) | set(self._record_observers)),
                # Transport-open is not an independently verified Angel broker-auth acknowledgement.
                "normalized_observer_authentication": {
                    "state": "NOT_VERIFIABLE",
                    "authenticated": False,
                    "evidence": "NO_BROKER_AUTH_ACKNOWLEDGEMENT",
                    "transport_open_is_authentication": False,
                    "subscription_send_is_authentication": False,
                    "authentication_acknowledgement_observed": False,
                    "parity_generation_activation_allowed": False,
                },
                "socket_health_by_group": socket_health_by_group,
                "socket_delivery_progress_by_group": self._delivery_progress_locked(sockets, time.monotonic()),
                "async_callback_dispatch": self._async_callback_dispatch,
                "callback_dispatch_by_group": {
                    f"{group.mode}:{group.shard}": adapter.snapshot()
                    for group, (generation, adapter) in self._callback_adapters.items()
                    if self._socket_generation.get(group) == generation
                },
                "callback_dispatch_retired_faults": {
                    key: dict(value) for key, value in self._callback_dispatch_retired_faults.items()
                },
                "delivery_errors": self._delivery_errors,
                "missing_callback_routes": self._missing_callback_routes,
                "missing_descriptor_records": self._missing_descriptor_records,
                "normalized_records_emitted": self._normalized_records_emitted,
                "normalized_delayed_source_records": self._normalized_delayed_source_records,
                "normalized_records_delivered": self._normalized_records_delivered,
                "raw_callback_attempts": self._raw_callback_attempts,
                "raw_callback_successes": self._raw_callback_successes,
                "slow_consumer_callback_threshold_ns": self._slow_consumer_callback_ns,
                "consumer_callback_metrics": {
                    owner: {kind: dict(metrics) for kind, metrics in kinds.items()}
                    for owner, kinds in self._consumer_callback_metrics.items()
                },
                "missing_exchange_type_frames": self._missing_exchange_type_frames,
                "ambiguous_token_frames": self._ambiguous_token_frames,
                "normalized_delivery_errors": self._normalized_delivery_errors,
                "normalized_exact_duplicate_rejections": self._normalized_exact_duplicate_rejections,
                "normalized_lane_fenced_rejections": self._normalized_lane_fenced_rejections,
                "normalized_admission_rejections": self._normalized_admission_rejections,
                "normalized_owner_inactive_rejections": self._normalized_owner_inactive_rejections,
                "wrong_group_token_frames": self._wrong_group_token_frames,
                "last_delivery_error": self._last_delivery_error,
                "normalizer_errors": self._normalizer_errors,
                "last_normalizer_error": self._last_normalizer_error,
                "ticks_received": self._ticks_received,
                "raw_frames_received": self._raw_frames_received,
                "invalid_frame_types": self._invalid_frame_types,
                "missing_token_frames": self._missing_token_frames,
                "invalid_exchange_type_frames": self._invalid_exchange_type_frames,
                "unmatched_frames": self._unmatched_frames,
                "exchange_mismatch_frames": self._exchange_mismatch_frames,
                "last_raw_frame_age_seconds": (
                    max(0.0, time.monotonic() - self._last_raw_frame_at)
                    if self._last_raw_frame_at is not None else None
                ),
                "last_raw_frame_age_seconds_by_group": {
                    f"{group.mode}:{group.shard}": max(0.0, time.monotonic() - at)
                    for group, at in self._last_raw_frame_at_by_group.items()
                    if group in sockets
                },
                "last_successful_route_age_seconds_by_group": {
                    f"{group.mode}:{group.shard}": max(0.0, time.monotonic() - at)
                    for group, at in self._last_successful_route_at.items()
                    if group in sockets
                },
                "last_successful_delivery_age_seconds_by_group": {
                    f"{group.mode}:{group.shard}": (
                        None if delivered_at is None
                        else max(0.0, time.monotonic() - delivered_at)
                    )
                    for group, delivered_at in self._last_successful_delivery_at.items()
                    if group in sockets
                },
                "runtime_started_at": self._runtime_started_at,
                "ticks_by_exchange_type": dict(self._ticks_by_exchange),
                "last_tick": dict(self._last_tick) if self._last_tick else None,
                "latest_tick_timestamp_ns": self._latest_tick_timestamp_ns,
                "latest_tick_timestamp_ns_by_exchange_type": dict(self._latest_tick_timestamp_ns_by_exchange_type),
                "latest_tick_timestamp_ns_by_group_exchange": {
                    f"{group.mode}:{group.shard}:{exchange_type}": timestamp_ns
                    for (group, exchange_type), timestamp_ns in self._latest_tick_timestamp_ns_by_group_exchange.items()
                    if group in sockets
                },
                "last_exchange_tick_age_seconds_by_exchange_type": {
                    str(exchange_type): max(
                        0.0, time.time() - timestamp_ns / 1_000_000_000
                    )
                    for exchange_type, timestamp_ns in self._latest_tick_timestamp_ns_by_exchange_type.items()
                },
                "last_exchange_tick_received_age_seconds_by_exchange_type": {
                    str(exchange_type): max(0.0, time.monotonic() - received_at)
                    for exchange_type, received_at in self._last_exchange_tick_received_at.items()
                },
                "last_raw_frame_age_seconds_by_exchange_group": {
                    f"{group.mode}:{group.shard}:{exchange_type}": max(0.0, time.monotonic() - received_at)
                    for (group, exchange_type), received_at in self._last_raw_frame_at_by_exchange_type.items()
                    if group in sockets
                },
                "connected_groups": [
                    f"{group.mode}:{group.shard}"
                    for group, socket in sockets.items()
                    if connected[group]
                ],
                "transport_threads_alive_groups": [
                    f"{group.mode}:{group.shard}"
                    for group, socket in sockets.items()
                    if bool(
                        health_by_group[group].get("transport_thread_alive", False)
                    )
                ],
                "transport_close_timed_out_groups": [
                    f"{group.mode}:{group.shard}"
                    for group, socket in sockets.items()
                    if bool(
                        health_by_group[group].get("transport_close_timed_out", False)
                    )
                ],
                "disconnected_groups": [
                    f"{group.mode}:{group.shard}"
                    for group, socket in sockets.items()
                    if not connected[group]
                ],
                "connect_failures": self._connect_failures,
                "auth_connect_deferred": self._auth_connect_deferred,
                "auth_connect_cooldown_remaining_seconds": round(self._auth_connect_cooldown_remaining(), 3),
                "broker_cooldown_remaining_seconds": self._broker_cooldown_remaining(),
                "last_connect_failure": dict(self._last_connect_failure) if self._last_connect_failure else None,
                "socket_failure_events": self._socket_failure_events,
                "last_socket_failure": dict(self._last_socket_failure) if self._last_socket_failure else None,
                "failure_recovery_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in self._failure_recovery_groups
                ),
                "failure_recovery_worker_active": self._failure_recovery_worker_active,
                "failure_recovery_pending_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in self._failure_recovery_pending_groups
                ),
                "failure_recovery_admission_rejections": self._failure_recovery_admission_rejections,
                "retired_transport_count": len(self._retired_transports),
                "retired_transport_close_start_pending_count": len(self._retired_transport_close_pending),
                "retired_transport_watch_pending_count": len(self._retired_transport_watch_pending),
                "callback_integrity_fault_pending_count": len(self._callback_integrity_fault_pending),
                "retired_transports": [dict(item) for item in self._retired_transports.values()],
                "retired_transport_groups": sorted({
                    str(item.get("group")) for item in self._retired_transports.values()
                }),
                "retired_callback_worker_count": len(self._retired_callback_workers),
                "callback_retirement_start_pending_count": len(self._callback_retirement_start_pending),
                "callback_retirement_inflight_count": len(self._callback_retirement_inflight),
                "callback_retirement_fenced_groups": sorted({
                    f"{record['group'].mode}:{record['group'].shard}"
                    for records in (self._callback_retirement_start_pending,
                                    self._callback_retirement_inflight,
                                    self._callback_retirement_watch_pending)
                    for record in records.values()
                }),
                "callback_retirement_watch_pending_count": len(self._callback_retirement_watch_pending),
                "retired_callback_workers": [dict(item) for item in self._retired_callback_workers.values()],
                "socket_operation_worker_count": len(self._socket_operation_workers),
                "socket_operation_workers": [dict(item) for item in self._socket_operation_workers.values()],
                "socket_operation_worker_timeouts": self._socket_operation_worker_timeouts,
                "socket_operation_worker_late_completions": self._socket_operation_worker_late_completions,
                "socket_operation_worker_late_failures": self._socket_operation_worker_late_failures,
                "socket_operation_worker_admission_rejections": self._socket_operation_worker_admission_rejections,
                "socket_operation_worker_failures": self._socket_operation_worker_failures,
                "socket_reconnect_backoff": self._group_reconnect.snapshot(time.monotonic()),
                "late_operation_reconcile_pending_groups": sorted(
                    f"{group.mode}:{group.shard}" for group in self._late_operation_reconcile_pending
                ),
                "recovery_attempts": self._recovery_attempts,
                "last_recovery_at": self._last_recovery_at,
                "recovery_backoff_current_seconds": self._recovery_backoff_current_seconds,
                "recovery_backoff_max_seconds": self._recovery_backoff_max_seconds,
                "recovery_backoff_errors": self._recovery_backoff_errors,
                "recovery_backoff_resets": self._recovery_backoff_resets,
                "recovery_backoff_last_error": self._recovery_backoff_last_error,
            }

    def _drain_shutdown_retirements(self, deadline: float) -> bool:
        """Retry retirement bookkeeping and wait only until the shared shutdown deadline.

        A close worker that remains alive at the deadline deliberately keeps the
        retired-session fence in place. The caller can then retain the singleton
        and a later close() call can retry pending watcher/worker starts.
        """
        while True:
            self._retry_pending_retired_transport_closes(allow_closed=True)
            self._retry_pending_retired_transport_watchers()
            self._retry_pending_callback_retirement_watchers()
            if time.monotonic() < deadline:
                self._retry_pending_callback_retirements()
            state = self.snapshot()
            # Socket-operation workers have their own bounded wait above in
            # close(). A late SDK operation remains separately observable, but
            # must not hold the transport-retirement drain open: the retirement
            # fence is specifically about close workers and watcher bookkeeping.
            # Callback stop workers and their late-exit watchers are also
            # owned by this manager. Returning early here races the singleton
            # retirement fence even when every transport has already closed.
            retirement_fields = (
                "retired_transport_count",
                "retired_transport_close_start_pending_count",
                "retired_transport_watch_pending_count",
                "retired_callback_worker_count",
                "callback_retirement_start_pending_count",
                "callback_retirement_inflight_count",
                "callback_retirement_watch_pending_count",
            )
            unresolved = {field: int(state.get(field, 0) or 0) for field in retirement_fields}
            if not any(unresolved.values()):
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                app_logger.warning(
                    "Common feed shutdown drain deadline expired; retired session remains fenced "
                    "state=%s",
                    {**unresolved, "socket_operation_worker_count": state.get("socket_operation_worker_count", 0)},
                )
                return False
            time.sleep(min(0.05, remaining))

    def close(self) -> None:
        # Every blocking phase consumes the same monotonic deadline. Independent
        # per-shard/per-adapter timeouts can otherwise multiply beyond the
        # service manager's process-stop budget.
        shutdown_deadline = time.monotonic() + max(0.0, self._shutdown_total_timeout_seconds)
        # Publish the shutdown fence before waiting for reconciliation. A
        # recovery pass may currently be inside broker I/O while holding the
        # reconcile lock; setting _closed first prevents its next socket from
        # being admitted once that operation returns.
        self._recovery_stop.set()
        self._recovery_wakeup.set()
        with self._lock:
            self._closed = True
        reconcile_lock_acquired = self._reconcile_lock.acquire(
            timeout=min(
                self._shutdown_reconcile_lock_timeout_seconds,
                max(0.0, shutdown_deadline - time.monotonic()),
            )
        )
        if not reconcile_lock_acquired:
            # A reconcile pass may be stuck in provider SDK I/O. Never let the
            # ASGI lifespan wait indefinitely for that lock: keep this manager
            # fenced and reachable so singleton admission cannot create a
            # second broker session beside the still-owned sockets. A later
            # shutdown retry can finish cleanup if the operation eventually exits.
            app_logger.error(
                "Common feed shutdown could not acquire reconcile lock within {:.2f}s; "
                "manager remains fenced for retry",
                self._shutdown_reconcile_lock_timeout_seconds,
            )
            raise TimeoutError("common feed shutdown reconcile lock deadline expired")
        try:
            with self._lock:
                recovery_thread = self._recovery_thread
                self._recovery_thread = None
                socket_items = list(self._sockets.items())
                callback_adapters = list(self._callback_adapters.items())
                pending_callback_retirements = list(self._callback_retirement_start_pending.values())
                self._callback_retirement_start_pending.clear()
                self._callback_adapters.clear()
                self._sockets.clear()
                self._socket_tokens.clear()
                self._socket_created_at.clear()
                self._connect_admission_granted_at.clear()
                self._last_raw_frame_at_by_group.clear()
                self._async_ingress_by_group.clear()
                self._async_ingress_by_exchange.clear()
                self._last_successful_route_at.clear()
                self._last_data_at.clear()
                self._last_successful_delivery_at.clear()
                self._socket_generation.clear()
                self._group_reconnect.retain(set())
                self._failure_recovery_groups.clear()
                self._failure_recovery_generation_by_group.clear()
                self._failure_recovery_pending_groups.clear()
                self._failure_recovery_pending_transports.clear()
                self._failure_recovery_pending_versions.clear()
                self._late_operation_reconcile_pending.clear()
                self._socket_failure_callback_pending.clear()
        finally:
            self._reconcile_lock.release()
        # The recovery supervisor may be waiting for _reconcile_lock. Release
        # that lock before joining it, otherwise every shutdown can burn the
        # full join timeout while the thread is unable to observe _closed.
        if recovery_thread is not None and recovery_thread is not current_thread():
            # The recovery loop is woken above and must actually exit before
            # close() reports success. A fixed one-second join could return
            # with a live daemon still logging during interpreter shutdown.
            recovery_thread.join(timeout=max(0.0, shutdown_deadline - time.monotonic()))
            if recovery_thread.is_alive():
                raise TimeoutError(
                    "common feed recovery supervisor did not stop before shutdown deadline"
                )
        # Do not hold either manager lock while waiting for consumer callbacks:
        # a callback may legitimately request subscription changes during shutdown.
        for group, (generation, adapter) in callback_adapters:
            self._stop_retired_callback_adapter(
                adapter, group, generation,
                timeout_seconds=min(1.0, max(0.0, shutdown_deadline - time.monotonic())),
            )
        # A failed worker start may have left adapters outside the active map.
        # Shutdown gets one final bounded stop attempt after the supervisor exits.
        for record in pending_callback_retirements:
            self._stop_retired_callback_adapter(
                record["adapter"], record["group"], record["generation"],
                timeout_seconds=min(1.0, max(0.0, shutdown_deadline - time.monotonic())),
            )
        # Retry callback retirement bookkeeping on every close attempt. A prior
        # watcher/stop-worker Thread.start() failure must not strand the singleton
        # permanently after the recovery supervisor has exited.
        self._retry_pending_callback_retirements()
        self._retry_pending_callback_retirement_watchers()
        # Wait briefly for in-flight SDK subscription mutations before closing
        # their sockets. Avoid racing close() against subscribe/unsubscribe calls.
        for group, socket in socket_items:
            with self._lock:
                pending_events = [
                    event for operation_id, event in self._socket_operation_events.items()
                    if self._socket_operation_workers.get(operation_id, {}).get("group")
                    == f"{group.mode}:{group.shard}"
                ]
            for event in pending_events:
                event.wait(timeout=max(0.0, shutdown_deadline - time.monotonic()))
            if any(not event.is_set() for event in pending_events):
                app_logger.warning(
                    "Common feed shutdown closing socket with broker operation still in flight group=%s:%s",
                    group.mode, group.shard,
                )
        # All socket closes share one deadline. Per-socket timeouts must not
        # multiply shutdown latency when several shards are active.
        # The SDK close path can spend up to ~11s across close_connection,
        # graceful join, abort, descriptor shutdown and final worker join.
        # Start every shard close promptly, then drain all retirements against
        # one deadline long enough for that bounded lower-level sequence.
        for group, socket in socket_items:
            self._close_socket_tracked(
                socket,
                group=group,
                generation=None,
                reason="manager_shutdown",
                timeout=0.1,
            )
        # Wait for fast/near-boundary closes to finish and for their watchers
        # to release retirement records. A genuinely stuck transport remains
        # visible and continues to block replacement-manager admission.
        # Wait for callbacks admitted before closure; new OPEN/ERROR callbacks
        # are rejected after _closed is set. Retired CLOSED remains admissible.
        observer_lock_acquired = self._transport_observer_dispatch_lock.acquire(
            timeout=max(0.0, shutdown_deadline - time.monotonic())
        )
        if observer_lock_acquired:
            self._transport_observer_dispatch_lock.release()
        else:
            app_logger.warning(
                "Common feed shutdown deadline expired waiting for admitted transport observers"
            )
        self._drain_shutdown_retirements(shutdown_deadline)

