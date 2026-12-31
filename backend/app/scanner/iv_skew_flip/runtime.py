"""Opt-in runtime wiring for the isolated IV Skew / IV Flip market-data path."""
from __future__ import annotations

from app.market_data.shared_index_expiry import (
    classify_index_expiry_dates, listed_index_option_expiries, locked_option_expiry_type_allowed,
)

from datetime import date, datetime, time as datetime_time, timedelta
from collections import deque
import json
import inspect
from threading import Event, RLock, Thread, local
from time import monotonic, monotonic_ns, time_ns
from typing import Any, Callable
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError
from html import escape
import math

from app.core.config import settings
from .alerts.notifications import (
    AmbiguousDeliveryError, TelegramRateLimitError, TelegramRejectedError,
    TelegramOutboxWorker,
)
from .alerts.session_notice import SCANNER_NAME, STREAMS as NOTICE_STREAMS, SessionNoticeWorker, readiness_proof, session_window
from zoneinfo import ZoneInfo

from app.core.database import SessionLocal
from app.models.iv_signal_event import IVSignalEvent

from .engine import (DEFAULT_CONFIGS, ScannerConfig, OptionQuote, Signal, evaluate_skew, evaluate_flip, evaluate_gamma_blast, confluence)
from .early_move import IVEarlyMoveDetector
from .basis import BasisHistory, calculate_basis, resolve_index_future_contracts
from .futures_context import FuturesPositioningContext, unavailable_context
from .equity_feed import IVWeightedEquityFeedAdapter, WeightedEquity
from .equity_pressure import ComponentSample, ComponentWeight, EquityComponentPressure
from .feed import IVSkewFlipFeedAdapter
from .sampler import IVOneSecondSampler
from .spot_feed import IVSpotFeedAdapter
from .shared_runner_feed import IVSharedRunnerOptionFeedAdapter, IVSharedRunnerSpotFeedAdapter, IVSharedRunnerFutureFeedAdapter, _shared_runner_ready
from .broker_iv import AngelOneBrokerIVCache
from .iv_provenance import live_iv_source_policy
from .model_iv_live import LiveModelIVLane


class _DisabledIVMarketDataTransport:
    """No-op transport for isolated tests; IV production data must come from SharedIndexMarketDataRunner."""

    def start(self, _descriptors, _callback):
        return ()

    def stop(self) -> None:
        return None

    def snapshot(self) -> dict[str, Any]:
        return {
            "status": "DISABLED_BY_SCOPE",
            "subscriptions": 0,
            "active_instruments": 0,
            "socket_groups": 0,
            "consumers": {},
            "owns_subscriptions": False,
        }


class _DisabledIVFutureContextFeed:
    """Fallback for isolated runtimes without the application shared runner."""

    def start(self, _contracts=()):
        return {"status": "DISABLED_BY_SCOPE", "owns_subscriptions": False}

    def contracts(self):
        return ()

    def snapshot(self, **_kwargs):
        return {
            "status": "DISABLED_BY_SCOPE",
            "source": "shared-index-market-data",
            "consumer": "iv-skew-flip-index-futures",
            "contract_count": 0,
            "contracts": [],
            "owns_subscriptions": False,
        }

    def stop(self) -> None:
        return None
from .alerts import AlertCooldownStore, IVEarlyEntryAlertEngine
from .alerts.data_adapter import contract_identity
from .alerts.oi_memory_lane import OIMemoryLane, OIQuoteObservation
from app.market_data.shared_index_market_data_runner import choose_locked_expiry
from app.market_data.shared_index_option_selection import LOCKED_OPTION_STRIKE_COUNTS
from .universe import resolve_option_universe, resolve_shared_option_universe

IST = ZoneInfo("Asia/Kolkata")


def _universe_selection_date(now: datetime, available_expiries=()):
    """Advance past today only when today is an actual listed expiry and its close has passed.

    Do not blindly add one day after 15:30: doing so on the day before expiry
    incorrectly skips a weekly/monthly contract that expires tomorrow.
    """
    if now.tzinfo is None:
        raise ValueError("universe selection requires a timezone-aware datetime")
    local_now = now.astimezone(IST)
    today = local_now.date()
    if local_now.time() < datetime_time(15, 30):
        return today
    expiry_dates = {str(value)[:10] for value in available_expiries}
    return today + timedelta(days=1) if today.isoformat() in expiry_dates else today


# IV scanner runs the explicitly selected NIFTY Weekly and BANKNIFTY Monthly chains.
# NIFTY Monthly remains registered for stable API/UI reporting but is not subscribed.
ALL_CHAIN_CONFIGS = (
    ("NIFTY_WEEKLY", DEFAULT_CONFIGS[0]),
    ("NIFTY_MONTHLY", ScannerConfig("NIFTY", "MONTHLY", 0.8, -0.8)),
    ("BANKNIFTY_MONTHLY", DEFAULT_CONFIGS[1]),
)
ACTIVE_CHAIN_CONFIGS = (ALL_CHAIN_CONFIGS[0], ALL_CHAIN_CONFIGS[2])
CHAIN_CONFIGS = ALL_CHAIN_CONFIGS


class IVSkewFlipRuntime:
    """Coordinate independent spot/option consumers and one-second samplers.

    This service is opt-in: callers explicitly invoke start(). It never places
    orders, starts another broker socket, or borrows another strategy's tracker.
    """

    def __init__(
        self,
        *,
        instrument_master: Any,
        spot_feed: IVSpotFeedAdapter | None = None,
        option_feed_factory: Callable[[str], IVSkewFlipFeedAdapter] | None = None,
        clock_ns: Callable[[], int] = time_ns,
        clock_datetime: Callable[[], datetime] | None = None,
        refresh_seconds: float = 1.0,
        evaluation_seconds: float = 60.0,
        equity_pressure_enabled: bool = False,
        equity_basket: tuple[WeightedEquity, ...] | None = None,
        equity_baskets: dict[str, tuple[WeightedEquity, ...]] | None = None,
        equity_feed_factory: Callable[[], IVWeightedEquityFeedAdapter] | None = None,
        equity_pressure_unavailable_reason: str | None = None,
        feed_manager: Any | None = None,
        shared_runner: Any | None = None,
        close_feed_manager: bool = False,
        broker_iv_cache: Any | None = None,
        observation_journal: Any | None = None,
        model_iv_lane: LiveModelIVLane | None = None,
        ai_shadow_lane: Any | None = None,
        research_capture: Any | None = None,
        durable_iv_attachment_factory: Callable[[str, IVOneSecondSampler], Any] | None = None,
        oi_memory_path: str | None = None,
        alert_persistence_path: str | None = None,
    ) -> None:
        if refresh_seconds < 1.0 or refresh_seconds > 3.0:
            raise ValueError("universe refresh cadence must be between 1 and 3 seconds")
        if feed_manager is not None:
            raise ValueError("IV runtime cannot accept a direct feed manager; use SharedIndexMarketDataRunner")
        if close_feed_manager:
            raise ValueError("IV runtime never owns or closes a broker feed manager")
        self.instrument_master = instrument_master
        self.feed_manager = None
        self.shared_runner = shared_runner
        self.close_feed_manager = False
        self.broker_iv_cache = broker_iv_cache
        self.model_iv_lane = model_iv_lane if model_iv_lane is not None else LiveModelIVLane(requested=False)
        self.observation_journal = observation_journal
        # Production attaches only to the application-owned shared index runner.
        # Isolated runtimes receive a no-op transport and cannot create sockets.
        if shared_runner is not None:
            self.spot_feed = spot_feed or IVSharedRunnerSpotFeedAdapter(
                shared_runner=shared_runner, clock_ns=clock_ns,
            )
        else:
            self.spot_feed = spot_feed or IVSpotFeedAdapter(
                feed=_DisabledIVMarketDataTransport(),
                clock_ns=clock_ns,
                persist_last_price=False,
            )
        self.future_feed = (
            IVSharedRunnerFutureFeedAdapter(shared_runner=shared_runner, clock_ns=clock_ns)
            if shared_runner is not None else _DisabledIVFutureContextFeed()
        )
        self._future_contracts: tuple[Any, ...] = ()
        self._basis_histories: dict[str, BasisHistory] = {}
        self._basis_analysis: dict[str, dict[str, Any]] = {}
        self._futures_context = FuturesPositioningContext()
        self.option_feed_factory = option_feed_factory or (
            (
                lambda stream_id: IVSharedRunnerOptionFeedAdapter(
                    shared_runner=shared_runner, stream_id=stream_id, clock_ns=clock_ns,
                    journal=None if getattr(shared_runner,"primary_live_enabled",False) else observation_journal,
                )
            ) if shared_runner is not None else (
                lambda stream_id: IVSkewFlipFeedAdapter(
                    feed=_DisabledIVMarketDataTransport(),
                    consumer=f"iv-skew-flip-{stream_id.lower()}",
                    clock_ns=clock_ns,
                )
            )
        )
        self.clock_ns = clock_ns
        self.clock_datetime = clock_datetime or (lambda: datetime.now(IST))
        if evaluation_seconds != 60.0:
            raise ValueError("signal evaluation cadence is fixed at 60 seconds")
        self.refresh_seconds = refresh_seconds
        self.evaluation_seconds = evaluation_seconds
        if not isinstance(equity_pressure_enabled, bool):
            raise ValueError("equity_pressure_enabled must be boolean")
        self.equity_pressure_enabled = equity_pressure_enabled
        self.equity_pressure_unavailable_reason = (
            str(equity_pressure_unavailable_reason).strip()
            if equity_pressure_unavailable_reason else None
        )
        self.equity_basket = tuple(equity_basket or ())
        self.equity_baskets = {
            str(symbol).strip().upper(): tuple(items)
            for symbol, items in (equity_baskets or {}).items()
        }
        if self.equity_baskets and set(self.equity_baskets) - {"NIFTY", "BANKNIFTY"}:
            raise ValueError("equity pressure supports only NIFTY and BANKNIFTY baskets")
        if any(not items for items in self.equity_baskets.values()):
            raise ValueError("each index requires a non-empty verified weight basket")
        if self.equity_pressure_enabled and not self.equity_basket and not self.equity_baskets:
            raise ValueError("equity pressure requires an injected verified weight basket")
        self.equity_feed_factory = equity_feed_factory or (
            lambda: IVWeightedEquityFeedAdapter(
                feed=_DisabledIVMarketDataTransport(), clock_ns=clock_ns,
            )
        )
        self._equity_feed: IVWeightedEquityFeedAdapter | None = None
        self._equity_pressures: dict[str, EquityComponentPressure] = {
            symbol: EquityComponentPressure(
                tuple(ComponentWeight(item.symbol, item.weight) for item in items)
            )
            for symbol, items in self.equity_baskets.items()
        }
        self._equity_pressure_by_underlying: dict[str, dict[str, Any]] = {}
        self._equity_pressure = (
            EquityComponentPressure(
                tuple(ComponentWeight(item.symbol, item.weight) for item in self.equity_basket)
            )
            if self.equity_pressure_enabled and self.equity_basket else None
        )
        self._equity_pressure_last_snapshot: dict[str, Any] = {
            "status": "UNAVAILABLE" if self.equity_pressure_unavailable_reason else "DISABLED",
            "reason": self.equity_pressure_unavailable_reason,
            "signals_allowed": False, "direction": "WAITING",
            "timeframe_agreement": False, "windows": {},
        }
        self._lock = RLock()
        # Serialize full startup/shutdown transactions, including slow external
        # feed registration and instrument-master loading.
        self._lifecycle_lock = RLock()
        self._refresh_serial_lock = RLock()
        self._stop = Event()
        # Coalesced durable-outbox notification, never on the broker callback.
        self._telegram_wakeup = Event()
        self._alert_wakeup = Event()
        self._pending_alert_samplers: dict[str, Any] = {}
        self._last_native_inputs: dict[str, tuple] = {}
        self._expedited_alert_cycles = 0
        self._native_alert_timing: dict[str, dict[str, Any]] = {}
        self._thread: Thread | None = None
        self._telegram_thread: Thread | None = None
        self._worker_restarts = {"refresh": 0, "telegram": 0}
        self._rows_by_stream: dict[str, tuple[dict[str, Any], ...]] = {}
        self._option_feeds: dict[str, IVSkewFlipFeedAdapter] = {}
        self._samplers: dict[str, IVOneSecondSampler] = {}
        # Explicit opt-in only. The default production runtime stays unchanged.
        self._durable_iv_attachment_factory = durable_iv_attachment_factory
        self._durable_iv_attachments: dict[str, Any] = {}
        # Quiesced, non-live samplers waiting to transfer history to their
        # replacement. Keep ownership across intermediate attach/cache errors.
        self._retired_sampler_handover: dict[str, IVOneSecondSampler] = {}
        self._universe_tokens: dict[str, tuple[str, ...]] = {}
        self._expiry_diagnostics: dict[str, dict[str, Any]] = {}
        # Instrument rows are immutable per runtime start. Cache only master
        # diagnostics; the Shared Runner roster remains authoritative every cycle.
        self._expiry_candidate_cache: dict[str, tuple[Any, tuple[str, ...]]] = {}
        self._master_expiry_cache: dict[str, tuple[Any, date, bool, str, str]] = {}
        self._consumer_recovery: dict[str, dict[str, Any]] = {}
        self._consumer_recovery_attempts: dict[str, int] = {}
        self._consumer_recovery_next_ns: dict[str, int] = {}
        self._last_refresh_ns: int | None = None
        self._active_refresh_cycles: dict[object, int] = {}
        self._active_refresh_phases: dict[object, tuple[str, int]] = {}
        self._refresh_context = local()
        self._last_refresh_phase: str | None = None
        self._last_refresh_cycle_duration_ns: int | None = None
        self._last_refresh_cycle_failed: bool | None = None
        self._last_error: dict[str, str] = {}
        self._last_evaluation_ns: int | None = None
        self._previous_atm_iv_diff: dict[str, float] = {}
        self._previous_atm_strike: dict[str, float] = {}
        self._signals: dict[str, dict[str, Any]] = {}
        self._blocked_streams: dict[str, str] = {}
        self._early_move_detectors = {stream_id: IVEarlyMoveDetector() for stream_id, _ in ACTIVE_CHAIN_CONFIGS}
        self._early_move: dict[str, dict[str, Any]] = {}
        self._early_move_retry = deque()
        self._early_move_retry_rejected = 0
        self.ai_shadow_lane = ai_shadow_lane
        self.research_capture = research_capture
        self._oi_memory_lane = None
        self._oi_memory_init_error = None
        if oi_memory_path:
            try:
                self._oi_memory_lane = OIMemoryLane(oi_memory_path, clock_ns=clock_ns)
            except (ValueError, TypeError) as exc:
                # Advisory configuration must never block native IV startup.
                self._oi_memory_init_error = type(exc).__name__
        alert_store = AlertCooldownStore(SessionLocal, cooldown_seconds=600)
        self._alert_persistence = None
        if alert_persistence_path is not None:
            from .alerts.async_persistence import AsyncIVAlertPersistence
            self._alert_persistence = AsyncIVAlertPersistence(
                alert_persistence_path, alert_store, self._persist_early_move_event,
                on_committed=self._on_alert_persistence_committed,
            )
            alert_store = self._alert_persistence
        self._early_entry_alerts = IVEarlyEntryAlertEngine(
            alert_store, ai_shadow_lane=ai_shadow_lane,
            frame_capture=research_capture,
            require_combined_futures=True,
            oi_memory_lane=self._oi_memory_lane,
            market_intelligence_mode=getattr(shared_runner,"_market_intelligence_mode","off"),
            market_intelligence_reader=(lambda: (
                shared_runner.strategy_epoch_snapshot()[1],shared_runner.market_intelligence_frames()))
                if shared_runner is not None and callable(getattr(shared_runner,"market_intelligence_frames",None))
                else None,
            max_iv_age_ns=getattr(broker_iv_cache, "max_age_ns", None),
            max_iv_comparison_interval_ns=getattr(broker_iv_cache, "max_momentum_interval_ns", None))
        self._telegram_outbox = TelegramOutboxWorker(SessionLocal, enforce_session_identity=shared_runner is not None)
        self._session_notice_worker = SessionNoticeWorker(SessionLocal)
        self._session_notice_proofs: dict[str, dict] = {}
        self._session_notice_reasons: dict[str, str] = {}
        self._telegram_delivery_by_underlying: dict[str, dict[str, Any]] = {}
        self._telegram_pause_until_ns = 0
        self._telegram_delivery = {"status": "STARTING", "last_attempt_ns": None, "last_error": None}
        self._started = False
        self._stopping = False
        self._page_update_callback: Callable[[dict[str, Any]], None] | None = None

    @staticmethod
    def _rows_for_symbol(instruments: list[dict[str, Any]], symbol: str) -> tuple[dict[str, Any], ...]:
        return tuple(
            item for item in instruments
            if str(item.get("exch_seg", "")).strip().upper() == "NFO"
            and str(item.get("instrumenttype", "")).strip().upper() == "OPTIDX"
            and str(item.get("name", "")).strip().upper() == symbol
        )

    def start(self, *, instruments: list[dict[str, Any]] | None = None) -> dict[str, Any]:
        # A separate re-entrant lock covers the entire lifecycle transaction.
        # Re-entrancy is required because failed startup calls stop() to unwind.
        with self._lifecycle_lock:
            return self._start_locked(instruments=instruments)

    def _start_locked(self, *, instruments: list[dict[str, Any]] | None = None) -> dict[str, Any]:
        with self._lock:
            if self._stopping:
                raise RuntimeError("IV scanner runtime is still stopping; retry after shutdown completes")
            if self._started:
                return self.snapshot()
        if instruments is None:
            rows_snapshot = getattr(self.shared_runner, "instrument_rows_snapshot", None)
            if not callable(rows_snapshot):
                raise RuntimeError("SHARED_RUNNER_REQUIRED: IV cannot prepare an independent instrument master")
            instruments = rows_snapshot()
        if not instruments:
            raise RuntimeError("Angel One instrument master is empty")
        rows = {
            stream_id: self._rows_for_symbol(instruments, config.symbol)
            for stream_id, config in ACTIVE_CHAIN_CONFIGS
        }
        if any(not values for values in rows.values()):
            missing = sorted(stream_id for stream_id, values in rows.items() if not values)
            raise LookupError(f"instrument master has no NFO option contracts for streams {missing}")
        # Resolve both enabled NSE index tokens before subscribing, so an
        # invalid master cannot leave the runtime half-started.
        for symbol in ("NIFTY", "BANKNIFTY"):
            self.instrument_master.resolve_index_instrument(symbol, "NSE")
        # Basis remains context-only. Production reads the futures already
        # subscribed by SharedIndexMarketDataRunner; it never adds subscriptions.
        future_contracts: tuple[Any, ...] = ()
        if self.equity_pressure_enabled and self.equity_baskets:
            # One physical quote consumer for the union of both top-10 baskets.
            # Shared constituents are resolved/subscribed once; each index still
            # applies its own official weight in its independent pressure engine.
            unique: dict[str, WeightedEquity] = {}
            for basket in self.equity_baskets.values():
                for item in basket:
                    unique.setdefault(item.symbol.strip().upper(), item)
            equity_feed = self.equity_feed_factory()
            # Keep ownership before start(): a shared-feed adapter can register
            # its consumer and then raise while subscribing.
            self._equity_feed = equity_feed
            try:
                equity_feed.start(self.instrument_master, tuple(unique.values()))
            except Exception as exc:
                cleanup = self.stop()
                if cleanup.get("status") != "STOPPED":
                    raise RuntimeError(
                        "IV equity-feed startup failed and cleanup is pending; retry stop before starting again"
                    ) from exc
                raise
        elif self.equity_pressure_enabled:
            equity_feed = self.equity_feed_factory()
            self._equity_feed = equity_feed
            try:
                equity_feed.start(self.instrument_master, self.equity_basket)
            except Exception as exc:
                cleanup = self.stop()
                if cleanup.get("status") != "STOPPED":
                    raise RuntimeError(
                        "IV equity-feed startup failed and cleanup is pending; retry stop before starting again"
                    ) from exc
                raise
        try:
            self.spot_feed.start(self.instrument_master, ("NIFTY", "BANKNIFTY"))
            self.future_feed.start(future_contracts)
            get_future_contracts = getattr(self.future_feed, "contracts", None)
            if callable(get_future_contracts):
                future_contracts = tuple(get_future_contracts())
        except Exception as exc:
            cleanup = self.stop()
            if cleanup.get("status") != "STOPPED":
                raise RuntimeError(
                    "IV spot/future-feed startup failed and cleanup is pending; retry stop before starting again"
                ) from exc
            raise
        if self._oi_memory_lane is not None:
            try:
                self._oi_memory_lane.start()
            except Exception as exc:
                self._oi_memory_init_error = type(exc).__name__
        try:
            self.model_iv_lane.start()
        except Exception:
            # Analytics availability is not a prerequisite for existing native
            # scanner startup or Shared Runner consumption.
            pass
        if self.ai_shadow_lane is not None:
            try:
                self.ai_shadow_lane.start()
            except Exception:
                pass
        if self.research_capture is not None:
            try:
                self.research_capture.start()
            except Exception:
                pass
        if self._alert_persistence is not None:
            self._alert_persistence.start()
        with self._lock:
            self._rows_by_stream = rows
            self._future_contracts = future_contracts
            self._basis_histories = {f"{item.underlying}:{item.expiry.isoformat()}": BasisHistory() for item in future_contracts}
            self._basis_analysis = {}
            self._futures_context = FuturesPositioningContext()
            self._started = True
            self._stop.clear()
            self._telegram_wakeup.clear()
            self._alert_wakeup.clear()
            self._pending_alert_samplers.clear()
            self._last_native_inputs.clear()
            self._expedited_alert_cycles = 0
            self._native_alert_timing.clear()
            self._thread = Thread(
                target=self._run,
                name="iv-skew-flip-universe-refresh",
                daemon=True,
            )
            self._thread.start()
            self._telegram_thread = Thread(
                target=self._run_telegram_notifications,
                name="iv-skew-flip-telegram-outbox",
                daemon=True,
            )
            self._telegram_thread.start()
        return self.snapshot()

    @staticmethod
    def _future_expiry_candidates(rows: tuple[dict[str, Any], ...], today: Any) -> list[str]:
        candidates: set[str] = set()
        for raw in {str(row.get("expiry", "")).strip().upper() for row in rows}:
            parsed = None
            for fmt in ("%d%b%Y", "%d%b%y", "%Y-%m-%d", "%d-%b-%Y", "%d-%b-%y"):
                try:
                    parsed = datetime.strptime(raw.upper(), fmt).date()
                    break
                except ValueError:
                    continue
            if parsed is not None and parsed >= today:
                candidates.add(parsed.isoformat())
        return sorted(candidates)

    def _cached_expiry_candidates(self, stream_id: str, rows: tuple, today: date) -> list[str]:
        cached = self._expiry_candidate_cache.get(stream_id)
        if cached is None or cached[0] is not rows:
            cached = (rows, tuple(self._future_expiry_candidates(rows, date.min)))
            self._expiry_candidate_cache[stream_id] = cached
        return [value for value in cached[1] if value >= today.isoformat()]

    def _master_expiry(self, stream_id: str, config: ScannerConfig, rows: tuple, now: datetime) -> str:
        local_now = now.astimezone(IST)
        day = local_now.date()
        after_close = local_now.time() >= datetime_time(15, 30)
        cached = self._master_expiry_cache.get(stream_id)
        if cached is None or cached[0] is not rows or cached[1:3] != (day, after_close):
            selected = choose_locked_expiry(rows, config.symbol, now=now)
            family = classify_index_expiry_dates(config.symbol, listed_index_option_expiries(rows, config.symbol))[date.fromisoformat(selected)]
            cached = (rows, day, after_close, selected, family)
            self._master_expiry_cache[stream_id] = cached
        return cached[3]

    def _invalidate_stream_signals(self, stream_id: str, config: ScannerConfig, reason: str) -> None:
        """Revoke live authorization immediately, independently of the 60s evaluator."""
        now_ns = self.clock_ns()
        self._mark_waiting(stream_id, now_ns, reason)
        self.model_iv_lane.invalidate(stream_id, reason)
        with self._lock:
            self._blocked_streams[stream_id] = reason
            self._session_notice_proofs.pop(stream_id, None)
            self._session_notice_reasons[stream_id] = reason
            self._early_move[stream_id] = {
                "state": "WATCH", "direction": None, "signals_allowed": False,
                "reason": reason, "baseline_status": "WARMING",
            }
        detector = self._early_move_detectors.get(stream_id)
        clear = getattr(detector, "clear_authorization", None)
        if callable(clear):
            clear(now_ns, reason)
        watch = getattr(self._early_entry_alerts, "watch", None)
        if callable(watch):
            watch(config.symbol, reason, now_ns)

    def _recover_failed_option_consumer(
        self, stream_id: str, feed: Any, now_ns: int,
    ) -> dict[str, Any]:
        """Recover a failed durable IV replay lane with bounded exponential backoff."""
        snapshotter = getattr(feed, "snapshot", None)
        if not callable(snapshotter):
            return {"status": "DIAGNOSTICS_UNAVAILABLE", "attempts": 0}
        try:
            # Decide whether the callable accepts now_ns before invoking it.
            # Catching TypeError from the invocation itself can hide a real bug
            # raised inside snapshot() and incorrectly retry diagnostics.
            try:
                snapshot_signature = inspect.signature(snapshotter)
            except (TypeError, ValueError):
                # Some extension/builtin callables do not expose a signature;
                # preserve the preferred keyword contract without masking errors.
                feed_snapshot = snapshotter(now_ns=now_ns)
            else:
                try:
                    snapshot_signature.bind(now_ns=now_ns)
                except TypeError:
                    feed_snapshot = snapshotter()
                else:
                    feed_snapshot = snapshotter(now_ns=now_ns)
        except Exception as exc:
            return {"status": "DIAGNOSTICS_ERROR", "last_error": type(exc).__name__}
        durable = feed_snapshot.get("durable_consumer", {}) if isinstance(feed_snapshot, dict) else {}
        status = str(durable.get("status") or "UNKNOWN").upper()
        if status != "FAILED":
            if status == "RUNNING":
                with self._lock:
                    self._consumer_recovery_attempts.pop(stream_id, None)
                    self._consumer_recovery_next_ns.pop(stream_id, None)
            result = {"status": status, "attempts": self._consumer_recovery_attempts.get(stream_id, 0)}
            with self._lock:
                self._consumer_recovery[stream_id] = result
            return result

        with self._lock:
            attempts = self._consumer_recovery_attempts.get(stream_id, 0)
            next_attempt_ns = self._consumer_recovery_next_ns.get(stream_id, 0)
        if now_ns < next_attempt_ns:
            result = {
                "status": "BACKOFF",
                "consumer_status": "FAILED",
                "attempts": attempts,
                "retry_in_ms": max(0, (next_attempt_ns - now_ns) // 1_000_000),
                "last_error": durable.get("last_error"),
            }
            with self._lock:
                self._consumer_recovery[stream_id] = result
            return result

        try:
            recover = getattr(feed, "recover_durable_consumer", None)
            if not callable(recover):
                recovery = {"status": "RECOVERY_UNAVAILABLE", "recovered": False}
            else:
                recovery = recover()
            recovered = bool(recovery.get("recovered")) if isinstance(recovery, dict) else bool(recovery)
            error = None
        except Exception as exc:
            recovered = False
            error = type(exc).__name__

        attempts += 1
        delay_seconds = min(5 * (2 ** min(attempts - 1, 4)), 60)
        result = {
            "status": "RECOVERY_REQUESTED" if recovered else "RECOVERY_FAILED",
            "consumer_status": "FAILED",
            "recovered": recovered,
            "attempts": attempts,
            "retry_delay_seconds": delay_seconds,
            "last_error": error or durable.get("last_error"),
        }
        with self._lock:
            self._consumer_recovery_attempts[stream_id] = attempts
            self._consumer_recovery_next_ns[stream_id] = now_ns + delay_seconds * 1_000_000_000
            self._consumer_recovery[stream_id] = result
        return result

    def _refresh_stream(self, stream_id: str, config: ScannerConfig, spot: Any, now: datetime, *, shared_snapshot: dict | None = None) -> None:
        symbol = stream_id
        try:
            rows = self._rows_by_stream[symbol]
            runner = getattr(self, "shared_runner", None)
            reader = getattr(runner, "strategy_option_roster_snapshot", None)
            if not callable(reader):
                reader = getattr(runner, "strategy_universe_snapshot", None)
            if shared_snapshot is None and callable(reader):
                shared_snapshot = reader()
            if shared_snapshot is not None:
                if not shared_snapshot.get("enabled") or not shared_snapshot.get("initial_option_bootstrap_done"):
                    raise RuntimeError("SHARED_RUNNER_UNIVERSE_NOT_READY")
                universe = resolve_shared_option_universe(
                    shared_snapshot["option_descriptors"], underlying=config.symbol,
                    expiry_type=config.expiry_type,
                    strike_count=LOCKED_OPTION_STRIKE_COUNTS[config.symbol],
                )
                selected_expiry = universe.expiry
                if date.fromisoformat(selected_expiry) < _universe_selection_date(now, (selected_expiry,)):
                    raise RuntimeError("SHARED_RUNNER_EXPIRY_ROLLOVER_PENDING")
            else:
                # Isolated/legacy read-only adapters have no authoritative roster API.
                selected_expiry = self._master_expiry(symbol, config, rows, now)
                family = self._master_expiry_cache[symbol][4]
                universe = resolve_option_universe(
                    rows, underlying=config.symbol, expiry_type=family,
                    spot=spot.price, today=date.fromisoformat(selected_expiry),
                    strike_count=LOCKED_OPTION_STRIKE_COUNTS[config.symbol],
                )
                if universe.expiry != selected_expiry:
                    raise RuntimeError("SHARED_RUNNER_EXPIRY_MISMATCH")
            selection_day = _universe_selection_date(now, (selected_expiry,))
            available_expiries = self._cached_expiry_candidates(symbol, rows, selection_day)
            tokens = universe.tokens
            with self._lock:
                self._expiry_diagnostics[symbol] = {
                    "selection_date": now.astimezone(IST).date().isoformat(),
                    "available_expiries": available_expiries,
                    "selected_expiry": universe.expiry,
                    "expiry_type": universe.expiry_type,
                    "selector": "SHARED_RUNNER_AUTHORITATIVE",
                }
                current_tokens = self._universe_tokens.get(symbol)
                feed = self._option_feeds.get(symbol)
                sampler = self._samplers.get(symbol)

            # A successful subscription is committed independently from sampler
            # startup. If sampler startup fails, the next refresh retries only
            # the sampler; it must not clear/re-register an unchanged consumer.
            matcher = getattr(feed, "attachment_matches", None)
            resolved = getattr(feed, "resolved_universe", None)
            attached = (matcher(universe) if callable(matcher) else
                        feed is not None and (not callable(resolved) or resolved() is not None))
            if current_tokens != tokens or not attached:
                self._invalidate_stream_signals(symbol, config, "OPTION_ROSTER_HANDOVER")
                # Preserve the early-move baseline only for exact overlapping
                # contracts, not retired tokens or a reused token on new expiry.
                old_universe = resolved() if callable(resolved) else None
                overlap = set(getattr(old_universe, "contracts", ())) & set(universe.contracts)
                detector = self._early_move_detectors.get(symbol)
                retain = getattr(detector, "retain_contracts", None)
                if callable(retain):
                    retain({str(contract.token) for contract in overlap})
                # Quiesce the old sampler before replacing its shared adapter.
                # A still-running sampler must not acknowledge a newer page.
                if sampler is not None:
                    self._mark_refresh_phase(f"{symbol}:SAMPLER_STOP")
                    sampler.stop()
                    old_thread = getattr(sampler, "_thread", None)
                    if old_thread is not None and old_thread.is_alive():
                        raise RuntimeError("SHARED_RUNNER_SAMPLER_STOP_TIMEOUT")
                    old_persistence = getattr(sampler, "_persistence_thread", None)
                    if old_persistence is not None and old_persistence.is_alive() is True:
                        raise RuntimeError("IV_PERSISTENCE_WORKER_STOP_TIMEOUT")
                    pending_ownership = getattr(sampler, "persistence_pending_ownership", None)
                    if callable(pending_ownership) and pending_ownership() is True:
                        raise RuntimeError("IV_PERSISTENCE_OWNERSHIP_PENDING")
                    # Stop the old drain only after its producer has quiesced.
                    # Retain ownership on failure so cleanup can retry safely.
                    attachment = self._durable_iv_attachments.get(symbol)
                    if attachment is not None:
                        if not attachment.stop():
                            raise RuntimeError("IV_SPOOL_WORKER_STOP_TIMEOUT")
                        self._durable_iv_attachments.pop(symbol, None)
                    # A stopped sampler belongs to the OLD attachment. Remove
                    # it from active readers before changing the adapter. If
                    # later attach/cache/start work fails, never restart it on
                    # the new roster or publish its old live metrics.
                    with self._lock:
                        if self._samplers.get(symbol) is sampler:
                            self._retired_sampler_handover[symbol] = sampler
                            self._samplers.pop(symbol)
                if feed is None:
                    feed = self.option_feed_factory(symbol)
                # Own the adapter before start(): start may partially register
                # with the shared feed before raising.
                with self._lock:
                    self._option_feeds[symbol] = feed
                try:
                    self._mark_refresh_phase(f"{symbol}:FEED_ATTACH")
                    feed.start(universe)
                except Exception:
                    with self._lock:
                        self._universe_tokens.pop(symbol, None)
                    raise
                with self._lock:
                    self._universe_tokens[symbol] = tokens
                    self._previous_atm_iv_diff.pop(symbol, None)
                    self._previous_atm_strike.pop(symbol, None)
                sampler = None

            self._mark_refresh_phase(f"{symbol}:CONSUMER_RECOVERY")
            recovery_snapshot = self._recover_failed_option_consumer(
                symbol, feed, self.clock_ns(),
            )
            if recovery_snapshot.get("status") in {"RECOVERY_FAILED", "BACKOFF"}:
                with self._lock:
                    self._last_error[f"{symbol}_DURABLE_CONSUMER"] = str(
                        recovery_snapshot.get("last_error") or recovery_snapshot.get("status")
                    )
            else:
                with self._lock:
                    self._last_error.pop(f"{symbol}_DURABLE_CONSUMER", None)

            if self.broker_iv_cache is not None:
                self._mark_refresh_phase(f"{symbol}:BROKER_IV_CACHE")
                self.broker_iv_cache.set_universe(symbol, universe)
                self.broker_iv_cache.start()

            self._mark_refresh_phase(f"{symbol}:SAMPLER_START")
            if sampler is None:
                sampler = IVOneSecondSampler(
                    quote_source=feed,
                    spot_provider=lambda name=config.symbol: self.spot_feed.spot_snapshot(name),
                    config=config,
                    interval_seconds=1.0,
                    clock_ns=self.clock_ns,
                    clock_datetime=self.clock_datetime,
                    history_session_factory=SessionLocal,
                    # Alert strategy retains the full 390-minute session window.
                    history_seconds=390 * 60,
                    on_signal_change=(lambda owner, key=symbol: self._request_alert_wakeup(key, owner))
                        if self.shared_runner is not None else None,
                    quote_enricher=(
                        (lambda quotes, sampled_at, key=symbol: self.broker_iv_cache.enrich_available(
                            key, quotes, now_ns=sampled_at,
                        )) if self.broker_iv_cache is not None else None
                    ),
                )
                with self._lock:
                    old_sampler = self._retired_sampler_handover.get(symbol)
                sampler.inherit_history(old_sampler, universe)
                # Retain sampler ownership before start(), just like feeds.
                # Inheritance completes before exposing the new owner. A
                # failed worker start retries this object, not the retired one.
                with self._lock:
                    self._samplers[symbol] = sampler
                    self._retired_sampler_handover.pop(symbol, None)
                if self._durable_iv_attachment_factory is not None:
                    attachment = self._durable_iv_attachment_factory(symbol, sampler)
                    if attachment is None:
                        raise RuntimeError("IV_SPOOL_ATTACHMENT_FACTORY_RETURNED_NONE")
                    # Retain the owner before startup so stop() can retry.
                    self._durable_iv_attachments[symbol] = attachment
                    attachment.start()
                sampler.start()
            else:
                # A previous attachment/start failure can leave an owned but
                # stopped sampler. Retry its spool before restarting producer.
                # Never allow a sampler to write to an undrained spool.
                if self._durable_iv_attachment_factory is not None:
                    attachment = self._durable_iv_attachments.get(symbol)
                    if attachment is None:
                        attachment = self._durable_iv_attachment_factory(symbol, sampler)
                        if attachment is None:
                            raise RuntimeError("IV_SPOOL_ATTACHMENT_FACTORY_RETURNED_NONE")
                        self._durable_iv_attachments[symbol] = attachment
                    attachment.start()
                sampler.start()

            with self._lock:
                self._last_error.pop(symbol, None)
                self._blocked_streams.pop(symbol, None)
        except Exception as exc:
            # Preserve known, bounded failure codes rather than leaking raw
            # exception text or collapsing all Shared Runner errors to RuntimeError.
            message = str(exc)
            prefix = message.split(":", 1)[0].strip()
            code = type(exc).__name__
            if (prefix.startswith("SHARED_RUNNER_") or prefix.startswith("IV_PERSISTENCE_")) and prefix.isidentifier() and len(prefix) <= 80:
                code = prefix
            elif isinstance(exc, LookupError) and "not uniformly spaced" in message:
                code = "NON_UNIFORM_SELECTED_STRIKE_WINDOW"
            with self._lock:
                self._last_error[symbol] = code
            self._invalidate_stream_signals(symbol, config, code)

    @staticmethod
    def _signal_payload(signal: Signal) -> dict[str, Any]:
        return {
            "strategy": signal.strategy,
            "direction": signal.direction,
            "value": signal.value,
            "threshold": signal.threshold,
            "status": signal.status,
            "reason": signal.reason,
        }

    def _mark_waiting(self, symbol: str, now_ns: int, reason: str) -> None:
        confluence_waiting = Signal("CONFLUENCE", None, 0.0, 2.0, "WAITING", reason)
        with self._lock:
            self._signals[symbol] = {
                "evaluated_at_ns": now_ns,
                "evaluation_interval_seconds": self.evaluation_seconds,
                "strategies": [
                    self._signal_payload(Signal("IV_SKEW", None, None, None, "WAITING", reason)),
                    self._signal_payload(Signal("IV_FLIP", None, None, None, "WAITING", reason)),
                    self._signal_payload(Signal("GAMMA_BLAST", None, None, None, "WAITING", reason)),
                ],
                "confluence": self._signal_payload(confluence_waiting),
                "data_ready": False,
                "signals_allowed": False,
            }

    def _evaluate_symbol(self, stream_id: str, config: ScannerConfig, now: datetime, now_ns: int) -> bool:
        symbol = stream_id
        if self._blocked_streams.get(symbol):
            self._mark_waiting(symbol, now_ns, self._blocked_streams[symbol])
            return True
        feed = self._option_feeds.get(symbol)
        sampler = self._samplers.get(symbol)
        spot = self.spot_feed.spot_snapshot(config.symbol)
        if feed is None or sampler is None or spot is None or not hasattr(feed, "latest_quotes"):
            self._mark_waiting(symbol, now_ns, "valid last-known spot, option feed and sampler are required")
            return True
        fresh_quotes = tuple(feed.latest_quotes())
        if not fresh_quotes:
            self._mark_waiting(symbol, now_ns, "no valid option observations are available")
            return True

        # Keep the complete selected strike ladder for ATM resolution, while
        # carrying the latest identity-validated broker observation for each
        # contract. Age is telemetry only; missing contracts remain explicit
        # placeholders so ATM never shifts to a neighboring strike.
        universe_getter = getattr(feed, "resolved_universe", None)
        universe = universe_getter() if callable(universe_getter) else None
        if universe is not None and getattr(universe, "contracts", None):
            fresh_by_identity = {
                (quote.underlying.upper(), quote.expiry, float(quote.strike), quote.option_type.upper(), str(quote.token or "")): quote
                for quote in fresh_quotes
            }
            quotes = tuple(
                fresh_by_identity.get((
                    str(universe.underlying).upper(), str(universe.expiry),
                    float(contract.strike), str(contract.option_type).upper(), str(contract.token),
                )) or OptionQuote(
                    underlying=str(universe.underlying).upper(),
                    expiry=str(universe.expiry),
                    strike=float(contract.strike),
                    option_type=str(contract.option_type).upper(),
                    timestamp_ns=0,
                    ltp=None,
                    token=str(contract.token),
                )
                for contract in universe.contracts
            )
        else:
            quotes = fresh_quotes

        # Quote age is not an eligibility gate. The engine validates timestamp
        # shape/order and contract identity; missing required pairs still fail
        # closed without substituting neighboring strikes.
        if self.broker_iv_cache is not None:
            quotes = self.broker_iv_cache.enrich_available(symbol, quotes, now_ns=now_ns)
        else:
            self._mark_waiting(symbol, now_ns, "Angel One broker-native IV worker is unavailable; live IV signals are fail-closed")
            return True
        skew = evaluate_skew(quotes, spot.price, now, now_ns, config)
        # Match universe selection: derive ATM from the latest valid spot and
        # break exact midpoint ties upward, never from a cached prior ATM.
        atm_strike = min(
            {quote.strike for quote in quotes},
            key=lambda strike: (abs(strike - spot.price), -strike),
        )
        previous_diff = self._previous_atm_iv_diff.get(symbol)
        if self._previous_atm_strike.get(symbol) != atm_strike:
            previous_diff = None
        flip = evaluate_flip(
            quotes, spot.price, now, now_ns, config, previous_diff,
        )
        if flip.value is not None and flip.status != "WAITING":
            # Keep the last confirmed side through the neutral hysteresis band.
            # A gradual -gap -> neutral -> +gap traversal must trigger once.
            # ATM/roster changes already clear this anchor.
            if abs(flip.value) >= config.min_flip_gap_iv_points:
                self._previous_atm_iv_diff[symbol] = flip.value
            elif previous_diff is None:
                self._previous_atm_iv_diff.pop(symbol, None)
            self._previous_atm_strike[symbol] = atm_strike
        elif previous_diff is None:
            self._previous_atm_iv_diff.pop(symbol, None)
            self._previous_atm_strike[symbol] = atm_strike

        gamma_events: list[Signal] = []
        for quote in quotes:
            if (
                not quote.token
                or now_ns < quote.timestamp_ns
            ):
                continue
            prior = sampler.oi_reference(quote.token, lookback_seconds=300)
            if prior is None:
                continue
            prior_quote = OptionQuote(
                underlying=prior.underlying, expiry=prior.expiry,
                strike=prior.strike, option_type=prior.option_type,
                timestamp_ns=prior.source_timestamp_ns, ltp=prior.mark,
                oi=prior.oi, token=prior.token,
            )
            gamma = evaluate_gamma_blast(
                quote, prior_quote,
                min_oi_drop_pct=config.gamma_min_oi_drop_pct,
                min_premium_rise_pct=config.gamma_min_premium_rise_pct,
            )
            if gamma.status == "SIGNAL":
                gamma_events.append(gamma)

        gamma_directions = {item.direction for item in gamma_events}
        if len(gamma_directions) == 1:
            direction = next(iter(gamma_directions))
            gamma_signal = Signal(
                "GAMMA_BLAST", direction, float(len(gamma_events)),
                float(config.gamma_min_oi_drop_pct), "SIGNAL",
                f"{len(gamma_events)} contracts confirm {direction} OI unwinding with premium expansion",
            )
        elif len(gamma_directions) > 1:
            gamma_signal = Signal(
                "GAMMA_BLAST", None, float(len(gamma_events)),
                float(config.gamma_min_oi_drop_pct), "NEUTRAL",
                "conflicting CE and PE unwinding signals; direction suppressed",
            )
        else:
            gamma_signal = Signal(
                "GAMMA_BLAST", None, 0.0,
                float(config.gamma_min_oi_drop_pct), "WAITING",
                "no confirmed five-minute OI reference with premium expansion",
            )

        combined = confluence((skew, flip, gamma_signal), required=2)
        with self._lock:
            self._signals[symbol] = {
                "evaluated_at_ns": now_ns,
                "evaluation_interval_seconds": self.evaluation_seconds,
                "strategies": [
                    self._signal_payload(skew),
                    self._signal_payload(flip),
                    self._signal_payload(gamma_signal),
                ],
                "confluence": self._signal_payload(combined),
                "data_ready": all(item.status != "WAITING" for item in (skew, flip)),
                # A directional output is allowed only after two independent
                # signal families agree. IV_SKEW and IV_FLIP alone are one
                # correlated IV-surface family and cannot authorize a signal.
                "signals_allowed": combined.status == "SIGNAL",
            }
        return True

    def _maybe_evaluate(self, now: datetime, now_ns: int) -> None:
        with self._lock:
            previous = self._last_evaluation_ns
        if previous is not None and now_ns - previous < int(self.evaluation_seconds * 1_000_000_000):
            return
        evaluated = False
        for stream_id, config in ACTIVE_CHAIN_CONFIGS:
            evaluated = self._evaluate_symbol(stream_id, config, now, now_ns) or evaluated
        if evaluated:
            with self._lock:
                self._last_evaluation_ns = now_ns

    @staticmethod
    def _persist_early_move_event(stream_id: str, config: ScannerConfig, spot_price: float, result: dict[str, Any]) -> None:
        """Persist only detector state transitions; repeated refreshes are idempotent."""
        state = str(result.get("state") or "").upper()
        direction = str(result.get("direction") or "").upper()
        if state not in {"PRE_MOVE", "CONFIRMED", "INVALIDATED"} or direction not in {"BULLISH", "BEARISH"}:
            return
        event_timestamp_ns = result.get("updated_at_ns") if state == "INVALIDATED" else result.get("evidence_at_ns")
        if isinstance(event_timestamp_ns, bool) or not isinstance(event_timestamp_ns, int) or event_timestamp_ns <= 0:
            return
        session = SessionLocal()
        try:
            exists = session.query(IVSignalEvent.id).filter_by(
                stream_id=stream_id, state=state, direction=direction,
                event_timestamp_ns=event_timestamp_ns,
            ).first()
            if exists:
                return
            tokens = result.get("qualifying_tokens") or []
            session.add(IVSignalEvent(
                stream_id=stream_id,
                underlying=config.symbol,
                expiry_type=config.expiry_type,
                state=state,
                direction=direction,
                event_timestamp_ns=event_timestamp_ns,
                source_timestamp_ns=result.get("source_timestamp_ns"),
                spot_timestamp_ns=result.get("spot_timestamp_ns"),
                spot_price=float(spot_price),
                volume_ratio=result.get("volume_ratio"),
                premium_change_pct=result.get("premium_change_pct"),
                iv_change_points=result.get("iv_change_points"),
                spot_change_pct=result.get("spot_change_pct"),
                contracts_confirming=int(result.get("contracts_confirming") or 0),
                qualifying_tokens=json.dumps(sorted({str(token) for token in tokens})),
                reason=str(result.get("reason") or ""),
            ))
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def _on_alert_persistence_committed(self, candidate, result, operation, context):
        """Only a committed store receipt can wake the Telegram outbox."""
        if operation != "record" or result.get("accepted") is not True:
            return
        self._wake_telegram_for_accepted_alerts({"accepted_alerts": (result,)})
        if self.ai_shadow_lane is not None:
            try:
                self.ai_shadow_lane.offer(
                    candidate, event_id=result["event_id"],
                    now_ns=context.get("now_ns", candidate.observed_at_ns),
                    spot_price=context.get("spot_price", candidate.spot),
                    spot_timestamp_ns=context.get("spot_timestamp_ns"),
                )
            except Exception:
                # Optional model telemetry cannot revoke the durable event.
                pass

    def _retry_early_move_events(self):
        # Refresh/stop owns the serialized producer; no SQL or disk waits.
        while self._early_move_retry:
            item = self._early_move_retry[0]
            if self._alert_persistence.early_move(*item) != "PENDING":
                return False
            self._early_move_retry.popleft()
        return True

    def _enqueue_early_move_event(self, stream_id, config, spot_price, result):
        lane = self._alert_persistence
        if lane is not None:
            # Keep transitions in source order when the staging queue is full.
            item = (stream_id, config, float(spot_price), dict(result))
            if self._retry_early_move_events():
                status = lane.early_move(*item)
                if status == "PENDING":
                    return status
                if status == "INVALID_PAYLOAD":
                    return status
            if len(self._early_move_retry) < 2048:
                self._early_move_retry.append(item)
                return "RETRY_PENDING"
            self._early_move_retry_rejected += 1
            return "RETRY_CAPACITY_EXHAUSTED"
        # Explicit isolated/offline runtime (no production persistence path).
        # Preserve synchronous API behavior for research and injected tests.
        try:
            self._persist_early_move_event(stream_id, config, spot_price, result)
            return "SAVED"
        except Exception as exc:
            return "ERROR:" + type(exc).__name__

    def _apply_equity_pressure_confirmation(self, underlying: str, result: dict[str, Any]) -> dict[str, Any]:
        """Require same-direction, fresh constituent pressure when dual-index mode is enabled."""
        if not self.equity_pressure_enabled or not self.equity_baskets:
            return result
        pressure = self._equity_pressure_by_underlying.get(str(underlying).upper())
        if not isinstance(pressure, dict):
            pressure = {}
        output = dict(result)
        output["constituent_pressure_status"] = pressure.get("status", "WAITING_FOR_FEED")
        output["constituent_pressure_direction"] = pressure.get("direction")
        output["constituent_pressure_signals_allowed"] = pressure.get("signals_allowed") is True
        state = str(output.get("state") or "").upper()
        direction = str(output.get("direction") or "").upper()
        if state not in {"PRE_MOVE", "CONFIRMED"}:
            return output
        if pressure.get("signals_allowed") is not True:
            output["option_signal_state"] = state
            output["state"] = "WATCH"
            output["signals_allowed"] = False
            output["reason"] = (
                "option early-move evidence is present; waiting for complete, source-valid "
                f"{underlying} constituent pressure confirmation"
            )
            return output
        pressure_direction = str(pressure.get("direction") or "").upper()
        if pressure_direction != direction:
            output["option_signal_state"] = state
            output["state"] = "INVALIDATED"
            output["signals_allowed"] = False
            output["reason"] = (
                f"option direction {direction} conflicts with {underlying} "
                f"constituent pressure {pressure_direction or 'WAITING'}"
            )
            return output
        output["constituent_pressure_confirmed"] = True
        output["reason"] = f"{output.get('reason', '')}; confirmed by {underlying} constituent pressure"
        return output

    def _evaluate_partial_native_alerts(self, *, config, feed, sampler, spot,
                                        coverage, quotes, expected, available, now_ns,
                                        allow_full=False):
        """Evaluate pair-local alerts on an exact roster with missing outer legs.

        Full-chain readiness, model IV and the broad detector retain their
        complete-coverage requirement. Observation age is not an entry gate.
        """
        if (not isinstance(coverage, dict)
                or coverage.get("status") not in {"LIVE", "PARTIAL", "LAST_KNOWN"}
                or type(expected) is not int or type(available) is not int
                or not 0 < available <= expected or (available == expected and not allow_full)
                or len(quotes) != available):
            return False
        universe_getter = getattr(feed, "resolved_universe", None)
        universe = universe_getter() if callable(universe_getter) else None
        if (universe is None or getattr(universe, "underlying", None) != config.symbol
                or not locked_option_expiry_type_allowed(config.symbol, getattr(universe, "expiry_type", None))
                or getattr(universe, "expiry", None) != sampler.configured_expiry):
            return False
        try:
            roster = tuple(universe.contracts)
            expected_ids = {
                (str(c.token), config.symbol, str(c.expiry), float(c.strike), str(c.option_type).upper())
                for c in roster
            }
            actual_ids = {contract_identity(q) for q in quotes}
            atm = float(universe.atm_strike)
            step = float(universe.strike_step)
            strikes = sorted({identity[3] for identity in expected_ids})
            if (not math.isfinite(step) or step <= 0
                    or not math.isfinite(spot.price) or spot.price <= 0
                    or len(roster) != expected or len(expected_ids) != expected
                    or expected != 2 * LOCKED_OPTION_STRIKE_COUNTS[config.symbol]
                    or len({identity[0] for identity in expected_ids}) != expected
                    or any(not identity[0] or identity[2] != universe.expiry for identity in expected_ids)
                    or any(not math.isfinite(strike) or strike <= 0 for strike in strikes)
                    or any(abs(b-a-step) > 1e-8 for a,b in zip(strikes,strikes[1:]))
                    or {(identity[3], identity[4]) for identity in expected_ids}
                        != {(strike, side) for strike in strikes for side in ("CE", "PE")}
                    or len(actual_ids) != len(quotes) or not actual_ids <= expected_ids
                    or not strikes or atm != strikes[len(strikes)//2]
                    or atm != min(strikes, key=lambda strike: (abs(strike - spot.price), -strike))
                    or any(type(q.timestamp_ns) is not int or not 0 < q.timestamp_ns <= now_ns for q in quotes)):
                return False
            required_atm = {identity for identity in expected_ids if identity[3] == atm}
            if len(required_atm) != 2 or not required_atm <= actual_ids:
                return False
            signal_reader = getattr(sampler, "signal_snapshot", sampler.snapshot)
            snapshot = signal_reader()
            if snapshot.get("status") not in {"LIVE", "LAST_KNOWN"}:
                return False
            samples = tuple(snapshot.get("live_samples", ()))
            identities = [contract_identity(row) for row in samples]
            if len(set(identities)) != len(identities):
                return False
            samples = tuple(row for row, identity in zip(samples, identities) if identity in actual_ids)
            if not required_atm <= {contract_identity(row) for row in samples}:
                return False
        except (AttributeError, TypeError, ValueError, KeyError):
            return False
        alert_evaluation = self._evaluate_native_alert(
            expedited=allow_full, sampler=sampler, spot=spot, expiry=universe.expiry,
            sampler_snapshot={**snapshot, "live_samples": samples},
            now=self.clock_datetime(), now_ns=now_ns, underlying=config.symbol,
            strike_step=step, max_consolidation_points=55.0 * step / 50.0,
            wall_tolerance_points=15.0 * step / 50.0,
            spot_sync_tolerance_points=5.0 * step / 50.0,
            futures_context=self._basis_analysis.get(config.symbol, {}).get("futures_positioning_shadow"),
        )
        self._wake_telegram_for_accepted_alerts(alert_evaluation)
        return True

    def _evaluate_native_alert(self, *, expedited=False, **kwargs):
        # Only expedited duplicates are skipped. The ordinary refresh retains
        # its session lifecycle, history, research and readiness obligations.
        symbol = kwargs["underlying"]
        snapshot = kwargs["sampler_snapshot"]
        # Feed the existing native capture into the shared owner's bounded
        # latest mailbox before local evaluation; no wait or new broker call.
        native_offer=getattr(self.shared_runner,"offer_market_intelligence_native_iv",None)
        if callable(native_offer) and getattr(self.shared_runner,"_market_intelligence_mode","off")!="off":
            native_offer(snapshot.get("live_samples",()),sampled_ns=kwargs["now_ns"])
        signature = None
        if self.shared_runner is not None and self.research_capture is None:
            try:
                rows = frozenset(
                    (contract_identity(x), x.source_timestamp_ns, x.spot_timestamp_ns,
                     x.spot_price, x.iv_timestamp_ns, x.iv_source, x.iv_input, x.iv,
                     getattr(x, "native_iv_capture_digest", None),
                     getattr(x, "iv_change_since_prev", None),
                     getattr(x, "iv_interval_seconds", None),
                     x.oi_timestamp_ns, x.oi, x.volume, x.ltp, x.bid, x.ask)
                    for x in snapshot.get("live_samples", ())
                )
                spot = kwargs["spot"]
                signature = (kwargs["sampler"], kwargs["expiry"], snapshot.get("status"),
                             kwargs["now_ns"]//60_000_000_000,
                             spot.timestamp_ns, spot.price, rows, kwargs.get("futures_context"))
            except (AttributeError, TypeError, ValueError):
                pass
        if expedited and signature is not None and self._last_native_inputs.get(symbol) == signature:
            return {}
        started_ns = monotonic_ns()
        result = self._early_entry_alerts.evaluate(**kwargs)
        duration_ms = round(max(0, monotonic_ns()-started_ns)/1e6, 3)
        # Separate source timestamps and local processing duration. Age is
        # diagnostic only and never changes admission or publication.
        now_ns = kwargs["now_ns"]
        def age_ms(stamp):
            return round((now_ns-stamp)/1e6, 3) if type(stamp) is int and 0 < stamp <= now_ns else None
        rows = tuple(snapshot.get("live_samples", ()))
        iv_ages = [age for x in rows
                   if getattr(x, "iv_source", None) == "ANGEL_ONE"
                   and getattr(x, "iv", None) is not None
                   and (age := age_ms(getattr(x, "iv_timestamp_ns", None))) is not None]
        quote_ages = [age for x in rows
                      if (age := age_ms(getattr(x, "source_timestamp_ns", None))) is not None]
        # Only paired source/sample/evaluation clocks can separate stages.
        # Missing or regressed timestamps remain unknown, not zero latency.
        def interval_ms(start, end):
            return round((end-start)/1e6, 3) if (
                type(start) is int and type(end) is int and 0 < start <= end <= now_ns) else None
        stages = {"native_iv_capture_to_sample": [], "option_source_to_sample": [],
                  "sample_to_evaluation": []}
        for row in rows:
            sampled = getattr(row, "sampled_at_ns", None)
            native_capture = (getattr(row, "iv_timestamp_ns", None)
                if getattr(row, "iv_source", None) == "ANGEL_ONE"
                and getattr(row, "iv", None) is not None else None)
            for name, begin, end in (
                ("native_iv_capture_to_sample", native_capture, sampled),
                ("option_source_to_sample", getattr(row, "source_timestamp_ns", None), sampled),
                ("sample_to_evaluation", sampled, now_ns),
            ):
                duration = interval_ms(begin, end)
                if duration is not None:
                    stages[name].append(duration)
        stage_timing = {name: {"known": len(values), "unknown": len(rows)-len(values),
                               "min_ms": min(values, default=None),
                               "max_ms": max(values, default=None)}
                        for name, values in stages.items()}
        flow = (kwargs.get("futures_context") or {}).get("market_flow") or {}
        previous = self._native_alert_timing.get(symbol, {})
        accepted = sum(item.get("accepted") is True for item in result.get("accepted_alerts", ())
                       if isinstance(item, dict)) if isinstance(result, dict) else 0
        self._native_alert_timing[symbol] = {
            "evaluated_at_ns": now_ns, "path": "EXPEDITED" if expedited else "REGULAR",
            "last_evaluation_ms": duration_ms,
            "max_evaluation_ms": max(previous.get("max_evaluation_ms", 0), duration_ms),
            "evaluations": previous.get("evaluations", 0)+1,
            "accepted_alerts": previous.get("accepted_alerts", 0)+accepted,
            "last_accepted_evaluation_ns": now_ns if accepted else previous.get("last_accepted_evaluation_ns"),
            "last_accepted_evaluation_ms": duration_ms if accepted else previous.get("last_accepted_evaluation_ms"),
            "option_samples": len(rows), "native_iv_available": len(iv_ages),
            "native_iv_missing": len(rows)-len(iv_ages),
            "oldest_native_iv_capture_age_ms": max(iv_ages, default=None),
            "newest_native_iv_capture_age_ms": min(iv_ages, default=None),
            "oldest_option_quote_age_ms": max(quote_ages, default=None),
            "futures_source_age_ms": age_ms(flow.get("source_timestamp_ns")),
            "spot_source_age_ms": age_ms(getattr(kwargs["spot"], "timestamp_ns", None)),
            "input_stage_timing": stage_timing,
            "input_timing_provenance": "PAIRED_SOURCE_AND_LOCAL_SAMPLE_CLOCKS_NOT_EXCHANGE_IV_PUBLICATION",
            "age_authorization": "DIAGNOSTIC_ONLY",
        }
        if signature is not None:
            self._last_native_inputs[symbol] = signature
        return result

    def _request_alert_wakeup(self, stream_id, owner):
        """A sampler may only notify for its current attachment; no I/O."""
        with self._lock:
            if (self._stop.is_set() or self._stopping or not self._started
                    or self._samplers.get(stream_id) is not owner
                    or stream_id not in dict(ACTIVE_CHAIN_CONFIGS)):
                return
            self._pending_alert_samplers[stream_id] = owner
            self._alert_wakeup.set()

    def _take_alert_wakeups(self):
        with self._lock:
            pending = self._pending_alert_samplers.copy()
            self._pending_alert_samplers.clear()
            self._alert_wakeup.clear()
            return pending

    @staticmethod
    def _option_signal_inputs(feed, now_ns):
        # Production adapters return coverage and quotes from a single
        # validated state read. Injected/legacy adapters keep their API.
        capture = getattr(feed, "signal_inputs", None)
        if callable(capture):
            return capture(now_ns=now_ns)
        reader = getattr(feed, "snapshot", None)
        if not callable(reader):
            return None, ()
        try:
            coverage = reader(now_ns=now_ns)
        except TypeError:
            coverage = reader()
        return coverage, tuple(feed.latest_quotes())

    def _run_expedited_alerts(self, pending):
        """Same runtime worker and admission guards; no universe or UI work."""
        if not pending:
            return
        if not self._refresh_serial_lock.acquire(blocking=False):
            # Coalesce with notifications received during a concurrent refresh.
            # Revalidate ownership so retired samplers cannot wake a new roster.
            for stream_id, owner in pending.items():
                self._request_alert_wakeup(stream_id, owner)
            return
        try:
            if self._stop.is_set() or self._stopping or not self._started:
                return
            now = self.clock_datetime()
            now_ns = self.clock_ns()
            window = session_window(now)
            if window is None or not window[1] <= now_ns < window[2]:
                return
            if not _shared_runner_ready(self.shared_runner, require_options=True):
                return
            # Refresh futures on the same isolated IV worker before evaluating.
            self._refresh_basis_analysis(now_ns)
            for stream_id, config in ACTIVE_CHAIN_CONFIGS:
                sampler = pending.get(stream_id)
                if (sampler is None or self._samplers.get(stream_id) is not sampler
                        or self._blocked_streams.get(stream_id) or self._stop.is_set()):
                    continue
                feed = self._option_feeds.get(stream_id)
                if feed is None:
                    continue
                try:
                    spot = self.spot_feed.spot_snapshot(config.symbol)
                    universe = feed.resolved_universe()
                    selection = self._expiry_diagnostics.get(stream_id, {})
                    if (spot is None or universe is None
                            or selection.get("selected_expiry") != universe.expiry
                            or selection.get("selection_date") != now.astimezone(IST).date().isoformat()
                            or set(universe.tokens) != set(self._universe_tokens.get(stream_id, ()))):
                        continue
                    coverage, quotes = self._option_signal_inputs(feed, now_ns)
                    if not isinstance(coverage, dict):
                        continue
                    self._evaluate_partial_native_alerts(
                        config=config, feed=feed, sampler=sampler, spot=spot,
                        coverage=coverage, quotes=quotes, expected=coverage.get("expected_contracts"),
                        available=coverage.get("available_contracts", len(quotes)),
                        now_ns=self.clock_ns(), allow_full=True)
                    with self._lock:
                        self._last_error.pop(f"{stream_id}_EXPEDITED", None)
                except Exception as exc:
                    with self._lock:
                        self._last_error[f"{stream_id}_EXPEDITED"] = type(exc).__name__
                    continue
            self._expedited_alert_cycles += 1
        finally:
            self._refresh_serial_lock.release()

    def _wake_telegram_for_accepted_alerts(self, evaluation):
        """Wake only after an accepted durable event, never on WATCH/rejections."""
        if isinstance(evaluation, dict) and any(
            isinstance(item, dict) and item.get("accepted") is True
            and type(item.get("event_id")) is int and item["event_id"] > 0
            for item in evaluation.get("accepted_alerts", ())
        ):
            self._telegram_wakeup.set()

    def _oi_memory_snapshot(self) -> dict:
        lane = self._oi_memory_lane
        if lane is None:
            return {}
        try:
            window, now_ns = session_window(self.clock_datetime()), self.clock_ns()
            return {symbol: lane.snapshot(symbol, window=window, now_ns=now_ns)
                    for symbol in ("NIFTY", "BANKNIFTY")}
        except Exception:
            return {}

    def _offer_oi_memory_quotes(self, symbol, feed, coverage, quotes, *, window, now_ns):
        """Use the already accepted raw option quote snapshot; no new subscription."""
        lane = self._oi_memory_lane
        if lane is None or window is None or not isinstance(coverage, dict):
            return False
        try:
            if coverage.get("status") not in {"LIVE", "PARTIAL", "LAST_KNOWN"}:
                return False
            universe = feed.resolved_universe()
            if (universe is None or universe.underlying != symbol
                    or not locked_option_expiry_type_allowed(symbol, universe.expiry_type)):
                return False
            expected = {(str(c.token), symbol, str(c.expiry), float(c.strike),
                         str(c.option_type).upper()) for c in universe.contracts}
            actual = {contract_identity(q) for q in quotes}
            expected_count = 2 * LOCKED_OPTION_STRIKE_COUNTS[symbol]
            strikes = {item[3] for item in expected}
            if (len(universe.contracts) != expected_count or len(expected) != expected_count
                    or coverage.get("expected_contracts", expected_count) != expected_count
                    or coverage.get("available_contracts", len(quotes)) != len(quotes)
                    or len(actual) != len(quotes) or not actual or not actual <= expected
                    or len({item[0] for item in expected}) != expected_count
                    or len(strikes)*2 != expected_count
                    or {(item[3], item[4]) for item in expected}
                       != {(strike, side) for strike in strikes for side in ("CE", "PE")}
                    or any(not item[0] or item[2] != universe.expiry
                           or not math.isfinite(item[3]) or item[3] <= 0 for item in expected)):
                return False
            observations = tuple(OIQuoteObservation(
                str(q.token), symbol, str(q.expiry), float(q.strike), str(q.option_type).upper(),
                q.timestamp_ns, q.oi, q.oi_timestamp_ns,
                bid=q.bid, ask=q.ask, bid_qty=q.bid_qty, ask_qty=q.ask_qty,
                ltp=q.ltp, volume=q.volume,
                depth_same_level_verified=q.depth_same_level_verified,
                day_volume_counter_verified=q.day_volume_counter_verified) for q in quotes if q.token is not None)
            return lane.offer(symbol, observations, window=window, now_ns=now_ns,
                              roster_complete=actual == expected and len(observations) == expected_count)
        except Exception:
            # Any malformed advisory input must not suppress the native scanner.
            return False

    def _evaluate_early_move(self, now_ns: int) -> tuple[dict, dict]:
        if self._alert_persistence is not None:
            self._retry_early_move_events()
        """Run the short-window alert path and capture bounded readiness evidence."""
        notice_proofs, notice_reasons = {}, {}
        window = session_window(self.clock_datetime()) if self.shared_runner is not None else None
        for stream_id, config in ACTIVE_CHAIN_CONFIGS:
            notice_reasons[stream_id] = "WAITING_FOR_ALERT_INPUTS" if window else "MARKET_CLOSED"
            watch = getattr(self._early_entry_alerts, "watch", None)
            feed = self._option_feeds.get(stream_id)
            sampler = self._samplers.get(stream_id)
            spot = self.spot_feed.spot_snapshot(config.symbol)
            if self._blocked_streams.get(stream_id) or feed is None or sampler is None or spot is None:
                self.model_iv_lane.invalidate(stream_id, "WAITING_FOR_SPOT_OR_FEED")
                self._early_move[stream_id] = {
                    "state": "WATCH", "direction": None, "signals_allowed": False,
                    "reason": "waiting for valid last-known spot, option feed and sampler",
                    "baseline_status": "WARMING",
                }
                if callable(watch):
                    watch(config.symbol, "WAITING_FOR_SPOT_OR_FEED", now_ns)
                continue
            model_offered = False
            try:
                # Full-chain consumers still require complete coverage.
                # Pair-local alerts can evaluate a verified partial roster below.
                coverage, quotes = self._option_signal_inputs(feed, now_ns)
                self._offer_oi_memory_quotes(config.symbol, feed, coverage, quotes,
                                             window=window, now_ns=now_ns)
                if coverage is None:
                    self.model_iv_lane.invalidate(stream_id, "WAITING_FOR_OPTION_COVERAGE")
                    self._early_move[stream_id] = {
                        "state": "WATCH", "direction": None, "signals_allowed": False,
                        "reason": "waiting for authoritative option quote coverage",
                        "baseline_status": "WARMING",
                    }
                    if callable(watch):
                        watch(config.symbol, "WAITING_FOR_OPTION_COVERAGE", now_ns)
                    continue
                expected = coverage.get("expected_contracts") if isinstance(coverage, dict) else None
                available = coverage.get("available_contracts", len(quotes)) if isinstance(coverage, dict) else None
                if (
                    isinstance(expected, bool) or not isinstance(expected, int) or expected <= 0
                    or isinstance(available, bool) or not isinstance(available, int)
                    or available != expected or len(quotes) != expected
                ):
                    self.model_iv_lane.invalidate(stream_id, "INCOMPLETE_OPTION_COVERAGE")
                    expected_label = expected if isinstance(expected, int) and not isinstance(expected, bool) else "?"
                    available_label = available if isinstance(available, int) and not isinstance(available, bool) else "?"
                    self._early_move[stream_id] = {
                        "state": "WATCH", "direction": None, "signals_allowed": False,
                        "reason": (
                            "option quote coverage incomplete: "
                            f"{available_label}/{expected_label} valid broker observations available"
                        ),
                        "baseline_status": "WAITING_FOR_COMPLETE_OPTION_UNIVERSE",
                    }
                    partial_evaluated = self._evaluate_partial_native_alerts(
                        config=config, feed=feed, sampler=sampler, spot=spot,
                        coverage=coverage, quotes=quotes, expected=expected,
                        available=available, now_ns=now_ns,
                    )
                    self._early_move[stream_id]["partial_native_alerts_evaluated"] = partial_evaluated
                    if not partial_evaluated and callable(watch):
                        watch(config.symbol, "INCOMPLETE_OPTION_COVERAGE", now_ns)
                    continue
                signal_reader = getattr(sampler, "signal_snapshot", sampler.snapshot)
                sampler_snapshot = signal_reader()
                expiry = sampler.configured_expiry
                universe = feed.resolved_universe() if callable(getattr(feed, "resolved_universe", None)) else None
                if self.model_iv_lane.configured:
                    try:
                        self.model_iv_lane.offer(
                            stream_id, config, universe, quotes, spot, self.clock_datetime(), now_ns,
                            sampler_snapshot.get("live_samples", ()),
                        )
                        model_offered = True
                    except Exception:
                        self.model_iv_lane.invalidate(stream_id, "MODEL_ADMISSION_ERROR")
                strike_step = float(getattr(universe, "strike_step", 50.0 if config.symbol == "NIFTY" else 100.0))
                # BANKNIFTY alert thresholds are strike-grid scaled and clearly
                # labelled PILOT until independent forward-outcome validation.
                alert_scale = strike_step / 50.0
                alert_evaluation = self._evaluate_native_alert(
                    sampler=sampler, spot=spot, expiry=expiry, sampler_snapshot=sampler_snapshot,
                    now=self.clock_datetime(), now_ns=now_ns,
                    underlying=config.symbol, strike_step=strike_step,
                    max_consolidation_points=55.0 * alert_scale,
                    wall_tolerance_points=15.0 * alert_scale,
                    spot_sync_tolerance_points=5.0 * alert_scale,
                    futures_context=self._basis_analysis.get(config.symbol, {}).get("futures_positioning_shadow"),
                )
                self._wake_telegram_for_accepted_alerts(alert_evaluation)
                if window is not None:
                    try:
                        proof, reason = readiness_proof(
                            stream_id, window, now_ns, universe, spot, quotes,
                            sampler_snapshot, alert_evaluation,
                        )
                        notice_reasons[stream_id] = reason
                        if proof is not None:
                            notice_proofs[stream_id] = proof
                    except Exception:
                        # Readiness telemetry cannot suppress native signals.
                        notice_reasons[stream_id] = "READINESS_VALIDATION_ERROR"
                result = self._early_move_detectors[stream_id].update(
                    quotes=quotes,
                    metrics=sampler_snapshot.get("raw_live_metrics", ()),
                    spot_price=spot.price,
                    now_ns=now_ns,
                    spot_timestamp_ns=getattr(spot, "timestamp_ns", None),
                )
                result = self._apply_equity_pressure_confirmation(config.symbol, result)
                previous = self._early_move.get(stream_id, {})
                is_transition = (
                    result.get("state") != previous.get("state")
                    or result.get("direction") != previous.get("direction")
                    or result.get("evidence_at_ns") != previous.get("evidence_at_ns")
                )
                self._early_move[stream_id] = result
                if is_transition and result.get("state") in {"PRE_MOVE", "CONFIRMED", "INVALIDATED"}:
                    status = self._enqueue_early_move_event(stream_id, config, spot.price, result)
                    result["history_persistence"] = ("QUEUED" if status == "PENDING" else status)
                    if status not in {"PENDING", "SAVED"}:
                        result["history_persistence_error"] = status
                    self._early_move[stream_id] = result
            except Exception as exc:
                notice_proofs.pop(stream_id, None)
                notice_reasons[stream_id] = "ALERT_EVALUATION_FAILED"
                if not model_offered:
                    self.model_iv_lane.invalidate(stream_id, "MODEL_INPUT_READ_FAILED")
                if callable(watch):
                    watch(config.symbol, "EARLY_ENTRY_EVALUATION_FAILED", now_ns)
                self._early_move[stream_id] = {
                    "state": "WATCH", "direction": None, "signals_allowed": False,
                    "reason": f"{type(exc).__name__}: {exc}",
                    "baseline_status": "WARMING",
                }

        return notice_proofs, notice_reasons

    def _refresh_basis_analysis(self, now_ns: int) -> None:
        """Publish paired live spot/future basis for active shared-runner expiries."""
        future_snapshot = self.future_feed.snapshot(now_ns=now_ns)
        get_future_contracts = getattr(self.future_feed, "contracts", None)
        current_contracts = tuple(get_future_contracts()) if callable(get_future_contracts) else self._future_contracts
        if current_contracts != self._future_contracts:
            with self._lock:
                self._future_contracts = current_contracts
                for contract in current_contracts:
                    self._basis_histories.setdefault(
                        f"{contract.underlying}:{contract.expiry.isoformat()}", BasisHistory(),
                    )
        by_underlying: dict[str, list[dict[str, Any]]] = {"NIFTY": [], "BANKNIFTY": []}
        quotes = future_snapshot.get("quotes", {})
        contexts = {symbol: unavailable_context("FUTURE_UNAVAILABLE") for symbol in by_underlying}
        history_reader = getattr(self.future_feed, "pressure_history", None)
        try:
            pressure_history = (history_reader(contracts=current_contracts, quotes=quotes, now_ns=now_ns)
                if callable(history_reader) and future_snapshot.get("status") not in
                    {"STOPPED", "WAITING_FOR_SHARED_RUNNER"} else {})
        except Exception:
            pressure_history = {}
        pressure_inputs = {}
        for contract in current_contracts:
            quote = quotes.get(contract.token, {})
            spot = self.spot_feed.spot_snapshot(contract.underlying, now_ns=now_ns)
            fields = ("price", "volume", "bid", "ask", "bid_qty", "ask_qty", "oi")
            missing = [field for field in fields if quote.get(field) is None]
            recovered = 0
            if type(quote.get("timestamp_ns")) is int and spot is not None:
                try:
                    recovered = self._futures_context.advance_history(
                        underlying=contract.underlying, token=contract.token,
                        expiry=contract.expiry.isoformat(), observations=pressure_history.get(contract.token, ()),
                        now_ns=now_ns, latest_stamp=quote["timestamp_ns"],
                        latest_spot_stamp=spot.timestamp_ns)
                except Exception:
                    # Bounded recovery is optional; current quote remains authoritative.
                    pass
            pressure_inputs[contract.underlying] = {
                "source_timestamp_ns": quote.get("timestamp_ns"),
                "missing_fields": missing, "quote_status": quote.get("status"),
                "recovered_source_buckets": recovered,
                "oi_required": False, "source": "SHARED_RUNNER_ACCEPTED_TAPE_AND_LATEST",
            }
            try:
                contexts[contract.underlying] = self._futures_context.update(
                    underlying=contract.underlying, token=contract.token,
                    expiry=contract.expiry.isoformat(), quote=quote, spot=spot, now_ns=now_ns)
            except Exception:
                # Optional evidence cannot suppress the existing IV engine.
                contexts[contract.underlying] = unavailable_context("CONTEXT_ERROR")
            if spot is None or not quote.get("timestamp_ns") or quote.get("price") is None:
                by_underlying[contract.underlying].append({
                    "expiry": contract.expiry.isoformat(), "symbol": contract.symbol,
                    "status": "WAITING_FOR_SPOT_OR_FUTURE", "signals_allowed": False,
                })
                continue
            try:
                result = calculate_basis(
                    spot=spot.price, future=quote.get("price"),
                    spot_timestamp_ns=spot.timestamp_ns,
                    future_timestamp_ns=quote.get("timestamp_ns"), now_ns=now_ns,
                )
            except (TypeError, ValueError) as exc:
                by_underlying[contract.underlying].append({
                    "expiry": contract.expiry.isoformat(), "symbol": contract.symbol,
                    "status": "INVALID_QUOTE", "signals_allowed": False, "error": str(exc),
                })
                continue
            result.update({"expiry": contract.expiry.isoformat(), "symbol": contract.symbol})
            history = self._basis_histories.get(f"{contract.underlying}:{contract.expiry.isoformat()}")
            if history is not None and result.get("status") in {"LIVE", "LAST_KNOWN"}:
                history.add({**result, "timestamp_ns": max(spot.timestamp_ns, quote["timestamp_ns"])})
                result["history"] = history.snapshot(now_ns)
            by_underlying[contract.underlying].append(result)
        self._basis_analysis = {
            symbol: {
                "status": "LIVE" if any(item.get("status") == "LIVE" for item in items) else
                          "LAST_KNOWN" if items and any(item.get("status") == "LAST_KNOWN" for item in items) else
                          "UNSYNCHRONIZED" if items and any(item.get("status") == "UNSYNCHRONIZED" for item in items) else
                          "WAITING_FOR_TICKS",
                "expiry_contracts": items,
                "futures_positioning_shadow": contexts[symbol],
                "futures_pressure_inputs": pressure_inputs.get(symbol, {
                    "missing_fields": ["price", "volume", "bid", "ask", "bid_qty", "ask_qty", "oi"],
                    "recovered_source_buckets": 0, "quote_status": "UNAVAILABLE", "oi_required": False}),
                "signals_allowed": False,
                "note": "Context only; never independently authorizes an IV signal or order.",
            }
            for symbol, items in by_underlying.items()
        }

    def _refresh_equity_pressure(self, now_ns: int) -> None:
        if self.equity_pressure_enabled and self.equity_baskets:
            # The shared feed has one quote per unique symbol. Fan those quotes
            # into both independent weighted pressure calculators without
            # fetching/subscribing a common constituent twice.
            shared_feed = self._equity_feed
            shared_error: Exception | None = None
            try:
                shared_snapshot = (
                    shared_feed.snapshot(now_ns=now_ns) if shared_feed is not None
                    else {"status": "STOPPED", "quotes": {}, "signals_allowed": False}
                )
            except Exception as exc:
                shared_error = exc
                shared_snapshot = {"status": "ERROR", "quotes": {}, "signals_allowed": False}
            shared_quotes = shared_snapshot.get("quotes", {})
            snapshots: dict[str, dict[str, Any]] = {}
            for underlying, basket in self.equity_baskets.items():
                pressure = self._equity_pressures[underlying]
                expected = sorted(item.symbol for item in basket)
                quotes = {symbol: shared_quotes[symbol] for symbol in expected if symbol in shared_quotes}
                available_symbols = sorted(quotes)
                fresh_symbols = sorted(set(shared_snapshot.get("fresh_symbols", [])) & set(expected))
                missing_symbols = sorted(set(expected) - set(available_symbols))
                shared_status = shared_snapshot.get("status", "WAITING_FOR_TICKS")
                feed_status = (
                    "LIVE" if not missing_symbols and len(fresh_symbols) == len(expected) else
                    "LAST_KNOWN" if not missing_symbols else
                    "PARTIAL" if available_symbols else
                    "WAITING_FOR_TICKS" if shared_status == "PARTIAL" else
                    shared_status
                )
                feed_allowed = bool(expected) and not missing_symbols
                try:
                    if shared_error is not None:
                        raise shared_error
                    for symbol, quote in quotes.items():
                        pressure.update(ComponentSample(
                            symbol=symbol, timestamp_ns=quote["timestamp_ns"], ltp=quote["ltp"]
                        ))
                    pressure_snapshot = pressure.snapshot(now_ns=now_ns)
                    allowed = bool(
                        feed_allowed
                        and pressure_snapshot.get("signals_allowed")
                        and pressure_snapshot.get("direction") in {"BULLISH", "BEARISH"}
                        and pressure_snapshot.get("timeframe_agreement")
                    )
                    snapshots[underlying] = {
                        **pressure_snapshot,
                        "enabled": True,
                        "feed": {
                            "status": feed_status,
                            "consumer": shared_snapshot.get("consumer"),
                            "expected_symbols": expected,
                            "fresh_symbols": fresh_symbols,
                            "available_symbols": available_symbols,
                            "missing_symbols": missing_symbols,
                            "signals_allowed": feed_allowed,
                            "shared_unique_symbols": shared_snapshot.get("expected_symbols", []),
                        },
                        "signals_allowed": allowed,
                    }
                except Exception as exc:
                    snapshots[underlying] = {
                        "status": "ERROR",
                        "enabled": True,
                        "direction": "WAITING",
                        "timeframe_agreement": False,
                        "windows": {},
                        "signals_allowed": False,
                        "error": f"{type(exc).__name__}: {exc}",
                        "feed": {
                            "status": "ERROR",
                            "consumer": getattr(shared_feed, "consumer", None),
                            "signals_allowed": False,
                            "expected_symbols": expected,
                            "fresh_symbols": fresh_symbols,
                            "available_symbols": available_symbols,
                            "missing_symbols": missing_symbols,
                        },
                    }
            with self._lock:
                self._equity_pressure_by_underlying = snapshots
                self._equity_pressure_last_snapshot = snapshots.get("NIFTY", {
                    "status": "WAITING_FOR_FEED", "enabled": True, "signals_allowed": False,
                    "direction": "WAITING", "timeframe_agreement": False, "windows": {},
                })
            return
        if not self.equity_pressure_enabled or self._equity_feed is None or self._equity_pressure is None:
            with self._lock:
                self._equity_pressure_last_snapshot = {
                    "status": "UNAVAILABLE" if self.equity_pressure_unavailable_reason else "DISABLED",
                    "reason": self.equity_pressure_unavailable_reason,
                    "signals_allowed": False, "direction": "WAITING",
                    "timeframe_agreement": False, "windows": {},
                }
            return
        feed_snapshot = self._equity_feed.snapshot(now_ns=now_ns)
        for symbol, quote in feed_snapshot.get("quotes", {}).items():
            self._equity_pressure.update(ComponentSample(
                symbol=symbol,
                timestamp_ns=quote["timestamp_ns"],
                ltp=quote["ltp"],
            ))
        pressure_snapshot = self._equity_pressure.snapshot(now_ns=now_ns)
        signals_allowed = bool(
            feed_snapshot.get("signals_allowed")
            and pressure_snapshot.get("signals_allowed")
            and pressure_snapshot.get("direction") in {"BULLISH", "BEARISH"}
            and pressure_snapshot.get("timeframe_agreement")
        )
        with self._lock:
            self._equity_pressure_last_snapshot = {
                **pressure_snapshot,
                "enabled": True,
                "feed": {
                    "status": feed_snapshot.get("status"),
                    "consumer": feed_snapshot.get("consumer"),
                    "expected_symbols": feed_snapshot.get("expected_symbols", []),
                    "fresh_symbols": feed_snapshot.get("fresh_symbols", []),
                    "missing_symbols": feed_snapshot.get("missing_symbols", []),
                    "signals_allowed": bool(feed_snapshot.get("signals_allowed")),
                },
                "signals_allowed": signals_allowed,
            }

    def set_page_update_callback(
        self, callback: Callable[[dict[str, Any]], None] | None
    ) -> None:
        """Install a best-effort observer for browser page updates only."""
        if callback is not None and not callable(callback):
            raise ValueError("page update callback must be callable")
        self._page_update_callback = callback

    def _mark_refresh_phase(self, phase: str) -> None:
        """Observational only; no new work, I/O, or worker ownership."""
        cycle = getattr(self._refresh_context, "cycle", None)
        if cycle is not None:
            with self._lock:
                if cycle in self._active_refresh_cycles:
                    self._active_refresh_phases[cycle] = (phase, monotonic_ns())

    def refresh_once(self) -> dict[str, Any]:
        with self._refresh_serial_lock:
            if self._stop.is_set() or self._stopping:
                return self.snapshot()
            return self._refresh_serialized()

    def _refresh_serialized(self) -> dict[str, Any]:
        started_ns = monotonic_ns()
        cycle = object()
        previous_cycle = getattr(self._refresh_context, "cycle", None)
        self._refresh_context.cycle = cycle
        with self._lock:
            self._active_refresh_cycles[cycle] = started_ns
            self._active_refresh_phases[cycle] = ("START", started_ns)
        failed = True
        try:
            result = self._refresh_once()
            failed = False
            return result
        finally:
            with self._lock:
                self._active_refresh_cycles.pop(cycle, None)
                phase = self._active_refresh_phases.pop(cycle, None)
                self._last_refresh_phase = phase[0] if phase else None
                self._last_refresh_cycle_duration_ns = max(0, monotonic_ns() - started_ns)
                self._last_refresh_cycle_failed = failed
                if failed:
                    self._session_notice_proofs.clear()
                    self._session_notice_reasons = {key: "REFRESH_FAILED" for key in NOTICE_STREAMS}
            self._refresh_context.cycle = previous_cycle

    def _refresh_once(self) -> dict[str, Any]:
        now = self.clock_datetime()
        if now.tzinfo is None:
            raise ValueError("runtime datetime must be timezone-aware")
        for stream_id, config in ACTIVE_CHAIN_CONFIGS:
            self._mark_refresh_phase(f"{stream_id}:EXPIRY")
            # Publish the authoritative listed expiry independently of spot/ATM
            # availability. The UI can always show the current contract month,
            # while option-universe resolution and calculations use the latest
            # valid source-timestamped spot observation regardless of age.
            try:
                rows = self._rows_by_stream.get(stream_id, ())
                selected_expiry = self._master_expiry(stream_id, config, rows, now)
                selection_day = _universe_selection_date(now, (selected_expiry,))
                available_expiries = self._cached_expiry_candidates(stream_id, rows, selection_day)
                with self._lock:
                    self._expiry_diagnostics[stream_id] = {
                        "selection_date": now.astimezone(IST).date().isoformat(),
                        "available_expiries": available_expiries,
                        "selected_expiry": selected_expiry,
                        "expiry_type": self._master_expiry_cache[stream_id][4],
                        "selector": "SHARED_RUNNER_AUTHORITATIVE",
                    }
            except Exception as exc:
                with self._lock:
                    self._last_error[stream_id] = f"EXPIRY_SELECTION_{type(exc).__name__}"
            self._mark_refresh_phase(f"{stream_id}:SPOT")
            spot = self.spot_feed.spot_snapshot(config.symbol)
            using_last_spot = False
            if spot is None:
                # A cached last-known spot is only a universe fallback when the
                # active feed is unavailable. It is not a new transport event;
                # the feed state remains separately visible in diagnostics.
                last_spot = getattr(self.spot_feed, "last_spot_snapshot", None)
                spot = last_spot(config.symbol) if callable(last_spot) else None
                if spot is None:
                    with self._lock:
                        self._last_error[stream_id] = (
                            f"WAITING_FOR_SPOT: {config.symbol} has no last-known "
                            "spot snapshot; option universe refresh is paused"
                        )
                    self._invalidate_stream_signals(stream_id, config, "WAITING_FOR_SPOT")
                    continue
                using_last_spot = True
            self._mark_refresh_phase(f"{stream_id}:UNIVERSE")
            self._refresh_stream(stream_id, config, spot, now)
            # _refresh_stream clears transient errors after a successful
            # subscription. Re-apply this explicit health state afterwards so
            # a stale quote cannot make the chain appear fully live.
            if using_last_spot:
                with self._lock:
                    # Preserve real universe/subscription/sampler failures. A
                    # cached spot explains the data source, not a failed refresh.
                    if not self._last_error.get(stream_id):
                        self._last_error[stream_id] = (
                            f"USING_LAST_SPOT_FOR_UNIVERSE_ONLY: {config.symbol} "
                            "shared spot transport unavailable; last-known value used for universe only"
                        )
                self._invalidate_stream_signals(stream_id, config, "USING_LAST_SPOT_FOR_UNIVERSE_ONLY")
        now_ns = self.clock_ns()
        self._mark_refresh_phase("BASIS")
        self._refresh_basis_analysis(now_ns)
        self._mark_refresh_phase("EQUITY_PRESSURE")
        self._refresh_equity_pressure(now_ns)
        self._mark_refresh_phase("EARLY_MOVE")
        notice_proofs, notice_reasons = self._evaluate_early_move(now_ns)
        self._mark_refresh_phase("EVALUATION")
        self._maybe_evaluate(now, now_ns)
        with self._lock:
            # Evaluation uses the captured source time; heartbeat measures
            # actual completion of core refresh work, not its start time.
            self._last_refresh_ns = self.clock_ns()
            self._session_notice_proofs = notice_proofs
            self._session_notice_reasons = notice_reasons
        self._mark_refresh_phase("SNAPSHOT")
        snapshot = self.snapshot()
        callback = self._page_update_callback
        if callable(callback):
            self._mark_refresh_phase("PAGE_CALLBACK")
            try:
                callback(snapshot)
            except Exception:
                # UI fan-out is observational; it must never interrupt IV sampling.
                pass
        return snapshot

    @staticmethod
    def _telegram_chat_id() -> str:
        """Prefer the IV-specific destination; fall back to the existing Telegram admin allowlist."""
        explicit = str(settings.TELEGRAM_CHAT_ID or "").strip()
        if explicit:
            return explicit
        admin_ids = str(settings.TELEGRAM_ADMIN_CHAT_IDS or "").strip()
        return next((item.strip() for item in admin_ids.split(",") if item.strip()), "")

    @staticmethod
    def _telegram_sender(payload: dict[str, Any]) -> None:
        """Send one persisted IV alert through Telegram Bot API; no secrets enter logs."""
        token = str(settings.TELEGRAM_BOT_TOKEN or "").strip()
        chat_id = IVSkewFlipRuntime._telegram_chat_id()
        if not token or not chat_id:
            raise RuntimeError("TELEGRAM_CONFIGURATION_MISSING")
        if payload.get("kind") == "SESSION_LIVE":
            observed = datetime.fromtimestamp(payload["observed_at_ns"]/1e9, IST).strftime("%d-%b-%Y %H:%M:%S IST")
            lines = [
                f"<b>{SCANNER_NAME.upper()}</b>",
                "🟢 <b>SCANNER LIVE</b>",
                f"<b>Market:</b> {escape(payload['underlying'])} {escape(payload['expiry_type'])}",
                f"<b>Session:</b> {escape(payload['session_date'])} • {escape(observed)}",
                f"<b>Angel One Shared Runner:</b> {payload['quote_contracts']}/{payload['expected_contracts']} current-session option quotes",
                f"<b>Native IV:</b> {payload['native_iv_contracts']}/{payload['expected_contracts']} • {payload['matched_pairs']} matched pairs",
                f"<b>Spot:</b> {payload['spot']:g} • ATM {payload['atm_strike']:g} • Expiry {escape(payload['expiry'])}",
                f"<b>Model IV:</b> {escape(str(payload.get('model_iv_status', 'WAITING')))}",
                f"<b>Alert engine:</b> evaluated • {escape(payload['alert_state'])} • {payload['completed_spot_bars']} completed spot bars",
                "Readiness only; strategy conditions must still qualify. Orders OFF.",
            ]
            if payload["underlying"] == "BANKNIFTY":
                lines.append("BANKNIFTY thresholds: PILOT; forward validation pending.")
        else:
            observed_ns = int(payload.get("observed_at_ns") or 0)
            observed = datetime.fromtimestamp(observed_ns / 1_000_000_000, tz=IST).strftime("%d-%b-%Y %H:%M:%S IST") if observed_ns else "—"
            direction = str(payload.get("direction") or "—").upper()
            emoji = "🟢" if direction == "BULLISH" else "🔴" if direction == "BEARISH" else "⚠️"
            metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
            checks = metadata.get("checks") if isinstance(metadata.get("checks"), dict) else {}
            change_times = checks.get("change_timestamps_ns") if isinstance(checks.get("change_timestamps_ns"), dict) else {}
            history_times = checks.get("history_timestamps_ns") if isinstance(checks.get("history_timestamps_ns"), dict) else {}
            wall_history_times = checks.get("wall_history_timestamps_ns")
            def format_change_time(value: Any) -> str:
                try:
                    stamp = int(value)
                    return datetime.fromtimestamp(stamp / 1_000_000_000, tz=IST).strftime("%H:%M:%S")
                except (TypeError, ValueError, OverflowError, OSError):
                    return "—"
            time_labels = {
                "ce_quote": "CE", "pe_quote": "PE", "target_quote": "Target",
                "target_oi": "Target OI", "wall_source": "Wall", "wall_oi": "Wall OI",
                "entry_quote": "Entry", "entry_oi": "Entry OI",
                "rejection_candle": "Rejection",
            }
            change_time_text = " • ".join(
                f"{label} {format_change_time(change_times[key])}"
                for key, label in time_labels.items() if key in change_times
            )
            if isinstance(history_times, dict):
                for key in ("ce", "pe", "target"):
                    values = history_times.get(key)
                    if isinstance(values, list) and values:
                        stamps = [format_change_time(item.get("quote")) for item in values if isinstance(item, dict)]
                        change_time_text += f" • {key.upper()} history " + ",".join(stamps)
            if isinstance(wall_history_times, list) and wall_history_times:
                stamps = [format_change_time(item.get("quote")) for item in wall_history_times if isinstance(item, dict)]
                change_time_text += " • Wall history " + ",".join(stamps)
            underlying = str(payload.get("underlying") or "NIFTY").strip().upper()
            expiry_label = str(payload.get("expiry_type") or ("FRONT EXPIRY" if underlying == "NIFTY" else "MONTHLY")).upper()
            calibration_label = " • PILOT THRESHOLDS" if underlying == "BANKNIFTY" else ""
            lines = [
                f"<b>{SCANNER_NAME.upper()}</b>",
                f"<b>{escape(underlying)} {expiry_label} IV EARLY ENTRY{calibration_label}</b>",
                f"<b>Strategy:</b> {escape(str(payload.get('strategy') or '—'))}",
                "<b>Source:</b> Angel One shared observations; broker-native IV when used",
                f"<b>Signal:</b> <b>{emoji} {escape(direction)}</b> • {escape(str(payload.get('option_type') or '—'))}",
                f"<b>Contract:</b> {escape(str(payload.get('strike') or '—'))} • Expiry {escape(str(payload.get('expiry') or '—'))}",
                f"<b>Spot:</b> {escape(str(payload.get('spot') or '—'))} • Premium: {escape(str(payload.get('premium') or '—'))}",
                f"<b>IV Δ:</b> {escape(str(payload.get('iv_change_points') if payload.get('iv_change_points') is not None else '—'))} pt • Volume: {escape(str(payload.get('volume_ratio') if payload.get('volume_ratio') is not None else '—'))}x",
                f"<b>Alert time:</b> {escape(observed)}",
                f"<b>Change times (IST):</b> {escape((change_time_text or 'Source timestamps saved in alert history')[:900])}",
                f"<b>Reason:</b> {escape(str(payload.get('reason') or 'Conditions satisfied')[:700])}",
                f"<b>Alert ID:</b> {int(payload.get('event_id') or 0)} • Alert only; no order placed",
            ]
            if metadata.get("market_intelligence") is not None:
                from app.market_data.market_intelligence_admission import alert_evidence_lines
                lines.extend(escape(line) for line in alert_evidence_lines(metadata.get("market_intelligence")))
            if underlying == "BANKNIFTY":
                lines.insert(2, "<b>Calibration:</b> Pilot thresholds scaled to the 100-point strike grid; forward validation pending")
        body = json.dumps({"chat_id": chat_id, "text": "\n".join(lines), "parse_mode": "HTML", "disable_web_page_preview": True}).encode("utf-8")
        request = Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=body, headers={"Content-Type": "application/json"}, method="POST",
        )
        try:
            with urlopen(request, timeout=5) as response:
                result = json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            # Telegram rate limits are retryable. Preserve its Retry-After
            # hint without exposing response URLs, headers, or bot credentials.
            if exc.code == 429:
                retry_after = None
                # Telegram commonly places retry_after in responseParameters
                # JSON; proxies may additionally expose a Retry-After header.
                try:
                    raw_retry_after = exc.headers.get("Retry-After") if exc.headers else None
                    if raw_retry_after is not None:
                        parsed = float(raw_retry_after)
                        if math.isfinite(parsed) and parsed >= 0:
                            retry_after = parsed
                except (TypeError, ValueError, OverflowError):
                    retry_after = None
                if retry_after is None:
                    try:
                        rejection = json.loads(exc.read().decode("utf-8"))
                        raw_retry_after = rejection.get("parameters", {}).get("retry_after")
                        parsed = float(raw_retry_after)
                        if math.isfinite(parsed) and parsed >= 0:
                            retry_after = parsed
                    except (AttributeError, UnicodeDecodeError, ValueError, TypeError, OverflowError):
                        retry_after = None
                raise TelegramRateLimitError(retry_after) from None
            # A 4xx (except 429 above) is a definitive configuration/request
            # rejection. A 5xx may be transient, so let the outbox retry it.
            if 400 <= exc.code < 500:
                raise TelegramRejectedError("TELEGRAM_API_REJECTED") from None
            raise RuntimeError("TELEGRAM_PROVIDER_TEMPORARY_FAILURE") from None
        except Exception:
            # Timeout, connection reset, or unreadable response may occur after
            # Telegram accepted the POST. Retrying could duplicate the alert.
            raise AmbiguousDeliveryError("TELEGRAM_DELIVERY_OUTCOME_UNKNOWN") from None
        if not isinstance(result, dict) or type(result.get("ok")) is not bool:
            raise AmbiguousDeliveryError("TELEGRAM_DELIVERY_OUTCOME_UNKNOWN")
        if result["ok"] is False:
            if result.get("error_code") == 429:
                parameters = result.get("parameters")
                hint = parameters.get("retry_after") if isinstance(parameters, dict) else None
                try:
                    retry_after = float(hint)
                    if not math.isfinite(retry_after) or retry_after < 0:
                        retry_after = None
                except (TypeError, ValueError, OverflowError):
                    retry_after = None
                raise TelegramRateLimitError(retry_after)
            raise TelegramRejectedError("TELEGRAM_API_REJECTED")

    def _process_telegram_outbox(self, now_ns: int) -> bool:
        if now_ns < self._telegram_pause_until_ns:
            return True
        configured = bool(
            str(settings.TELEGRAM_BOT_TOKEN or "").strip()
            and bool(self._telegram_chat_id())
        )
        try:
            result = self._telegram_outbox.process_one(
                now_ns=now_ns,
                sender=self._telegram_sender if configured else None,
                configured=configured,
            )
            if result.get("processed"):
                self._apply_telegram_rate_limit(result, now_ns)
                self._telegram_delivery = {
                    "status": str(result.get("status") or "UNKNOWN"),
                    "last_attempt_ns": now_ns,
                    "last_error": result.get("error"),
                    "delivery_timing": result.get("delivery_timing"),
                }
                symbol = result.get("underlying")
                if symbol in ("NIFTY", "BANKNIFTY"):
                    self._telegram_delivery_by_underlying[symbol] = {**self._telegram_delivery, "event_id": result.get("event_id")}
            elif not configured:
                self._telegram_delivery = {
                    "status": "WAITING_CONFIG",
                    "last_attempt_ns": self._telegram_delivery.get("last_attempt_ns"),
                    "last_error": "Telegram bot token or admin recipient is missing",
                }
            elif self._telegram_delivery.get("status") in {"STARTING", "DISABLED", "WAITING_CONFIG"}:
                self._telegram_delivery = {"status": "READY", "last_attempt_ns": None, "last_error": None}
            elif (result.get("reason") == "NO_DUE_NOTIFICATION"
                    and self._telegram_delivery.get("status") == "ERROR"
                    and self._telegram_delivery.get("last_error") == "OperationalError"):
                # A successful database poll proves worker recovery, not a
                # Telegram send. Keep the previous failure visible separately.
                self._telegram_delivery = {
                    "status": "READY", "last_attempt_ns": self._telegram_delivery.get("last_attempt_ns"),
                    "last_error": None, "last_recovered_error": "OperationalError",
                    "recovered_at_ns": now_ns,
                }
            return bool(result.get("processed"))
        except Exception as exc:
            # Delivery failures are isolated from the market-data and signal loop.
            self._telegram_delivery = {
                "status": "ERROR",
                "last_attempt_ns": now_ns,
                "last_error": type(exc).__name__,
            }
            return True

    def _apply_telegram_rate_limit(self, result, now_ns):
        # Both underlyings and operational notices use the same chat; a
        # 429 should pause the shared sender rather than burn other attempts.
        if result.get("error") == "TELEGRAM_RATE_LIMITED":
            due = result.get("next_attempt_ns")
            delay = max(1_000_000_000, due - now_ns) if type(due) is int else 5_000_000_000
            self._telegram_pause_until_ns = max(self._telegram_pause_until_ns, self.clock_ns() + delay)

    def _authorize_session_notice(self, stream, proof):
        """Use the newest completed refresh and recheck session/attachment before POST."""
        now_ns = self.clock_ns()
        window = session_window(self.clock_datetime())
        if (window is None or not window[1] <= now_ns < window[2]
                or not _shared_runner_ready(self.shared_runner, require_options=True)):
            return None
        # Locked affinity: spot + its selected option chain share the index
        # lane. Only the relevant socket must be connected; failures of the
        # other index or futures lane cannot suppress this notice.
        transport = self.shared_runner.lifecycle.snapshot(lightweight_transport=True).get("shared_websocket", {})
        group = "3:0" if stream == "NIFTY_WEEKLY" else "3:1"
        if (group not in transport.get("connected_groups", ())
                or group in transport.get("failure_recovery_groups", ())
                or group in transport.get("transport_close_timed_out_groups", ())):
            return None
        # Refresh the clock after obtaining transport health, including close boundary.
        now_ns = self.clock_ns()
        window = session_window(self.clock_datetime())
        if window is None or not window[1] <= now_ns < window[2]:
            return None
        with self._lock:
            latest = self._session_notice_proofs.get(stream)
            if (not self._started or self._stopping or self._stop.is_set()
                    or self._thread is None or not self._thread.is_alive()
                    or self._last_refresh_ns is None
                    or not 0 <= now_ns-self._last_refresh_ns <= max(15, self.refresh_seconds*4)*1e9
                    or stream in self._blocked_streams or latest is None
                    or latest["session_date"] != window[0]
                    or latest["expiry"] != proof["expiry"]
                    or latest["roster_tokens"] != proof["roster_tokens"]
                    or latest["atm_strike"] != proof["atm_strike"]):
                return None
            latest = dict(latest)
        lane = self.model_iv_lane.snapshot(compact=True)
        model = lane.get("chains", {}).get(stream, {})
        model_status = lane.get("status", "UNAVAILABLE")
        if model_status == "RUNNING":
            chain_status = str(model.get("status", "WAITING"))
            # A failed model transport cannot be described as LIVE; report
            # the failure even when there is no current renderable chain.
            if lane.get("circuit_state") == "BACKOFF":
                model_status = "BACKOFF"
            elif chain_status in {"UNAVAILABLE", "BACKOFF"}:
                model_status = chain_status
            else:
                model_status = (chain_status if model.get("expiry") == latest["expiry"]
                    and model.get("atm_strike") == latest["atm_strike"]
                    and type(model.get("spot_timestamp_ns")) is int
                    and window[1] <= model["spot_timestamp_ns"] <= now_ns
                    else "WAITING")
        return {**latest, "model_iv_status": model_status}

    def _process_session_notice(self, now_ns: int) -> bool:
        if self.shared_runner is None or now_ns < self._telegram_pause_until_ns:
            return False
        try:
            window = session_window(self.clock_datetime())
            if window is None:
                return False
            with self._lock:
                proofs = dict(self._session_notice_proofs)
            configured = bool(str(settings.TELEGRAM_BOT_TOKEN or "").strip() and self._telegram_chat_id())
            result = self._session_notice_worker.process_one(
                now_ns=now_ns, window=window, proofs=proofs,
                configured=configured, sender=self._telegram_sender if configured else None,
                authorize=self._authorize_session_notice,
            )
            self._apply_telegram_rate_limit(result, now_ns)
            with self._lock:
                self._session_notice_error = None
            return bool(result.get("processed"))
        except Exception as exc:
            # This is optional operational telemetry; never terminate the trade
            # outbox thread or leak provider credentials.
            with self._lock:
                self._session_notice_error = type(exc).__name__
            # A failure could have occurred after dispatch. Do not perform a
            # second HTTP attempt in this scheduler cycle.
            return True

    def _session_notice_snapshot(self):
        with self._lock:
            reasons = dict(self._session_notice_reasons)
            error = getattr(self, "_session_notice_error", None)
            started = self._started and not self._stopping and not self._stop.is_set()
        delivery = self._session_notice_worker.snapshot()
        now = self.clock_datetime()
        current_day = now.astimezone(IST).date().isoformat() if now.tzinfo else None
        if delivery["session_date"] != current_day:
            delivery = {"session_date": current_day, "by_stream": {}}
        if not started:
            reasons = {key: "RUNTIME_STOPPED" for key in NOTICE_STREAMS}
        elif session_window(now) is None:
            reasons = {key: "MARKET_CLOSED" for key in NOTICE_STREAMS}
        return {**delivery, "readiness": reasons, "last_error": error,
                "policy": "ONCE_PER_STREAM_PER_EXCHANGE_SESSION"}

    def _run_telegram_notifications(self) -> None:
        """Wake an idle durable sender on new admission; retain paced dispatch.

        Clear before querying, so a commit racing the empty query cannot lose
        its wakeup. Periodic fallback recovers existing rows/retries and
        commits from other processes. Successful/attempted dispatch remains
        paced, including provider rate limiting and operational notice fairness.
        """
        trade_streak = 0
        while not self._stop.is_set():
            self._telegram_wakeup.clear()
            now_ns = self.clock_ns()
            if now_ns < self._telegram_pause_until_ns:
                self._stop.wait(1.0)
                continue
            # Preserve trade priority, but a continuously nonempty trade
            # outbox must not starve either once-per-session readiness notice.
            # At most one actual dispatch per scheduler cycle.
            notice_turn = trade_streak >= 5
            notice_processed = notice_turn and self._process_session_notice(now_ns)
            attempted = bool(notice_processed)
            if notice_processed:
                trade_streak = 0
            elif not self._stop.is_set():
                trade_processed = self._process_telegram_outbox(self.clock_ns())
                attempted = bool(trade_processed)
                trade_streak = min(5, trade_streak + 1) if trade_processed else 0
                if not notice_turn and not trade_processed and not self._stop.is_set():
                    attempted = bool(self._process_session_notice(self.clock_ns()))
            if self._stop.is_set():
                break
            if attempted:
                # A new alert cannot bypass post-dispatch spacing.
                self._stop.wait(1.0)
            else:
                self._telegram_wakeup.wait(1.0)

    def _future_probe_markers(self):
        """Best-effort change hint from existing accepted futures references.

        No lifecycle scan, payload decoding, history traversal, callback or
        broker I/O. A busy state lock is a missed hint, never a lost quote.
        Authoritative roster/expiry/session checks still run at evaluation.
        """
        state_reader = getattr(self.shared_runner,"strategy_live_state",None)
        state = state_reader() if callable(state_reader) else getattr(self.shared_runner,"state",None)
        reader = getattr(state,"try_export_latest",None)
        if not callable(reader):
            return None
        contracts = tuple(self._future_contracts)
        expected = {f"NFO:NFO:{c.token}": c.underlying for c in contracts
                    if c.underlying in ("NIFTY", "BANKNIFTY")}
        if not expected:
            return None
        capture = reader(tuple(expected))
        if capture is None:
            return None
        records, failed = capture
        if failed:
            return None
        markers = {}
        for record in records:
            key = record.instrument.value
            underlying = expected.get(key)
            if (underlying is None or record.underlying != underlying
                    or record.instrument_type.value != "future"
                    or type(record.timestamp_ns) is not int or record.timestamp_ns <= 0
                    or record.exchange_timestamp_ns != record.timestamp_ns):
                continue
            markers[underlying] = (key, record.expiry, record.timestamp_ns,
                record.provider_session_id, record.provider_sequence_number,
                record.ltp, record.volume, record.oi, record.bid, record.ask,
                record.bid_qty, record.ask_qty)
        return markers

    def _queue_future_changes(self, baseline, latest):
        if baseline is None or latest is None:
            return False
        changed = False
        for stream_id, config in ACTIVE_CHAIN_CONFIGS:
            marker = latest.get(config.symbol)
            previous = baseline.get(config.symbol)
            # A roster replacement must pass regular universe maintenance.
            # Equal exchange timestamps can still carry changed depth/volume.
            if (marker is None or previous is None or marker[:2] != previous[:2]
                    or marker[2] < previous[2] or marker == previous):
                continue
            sampler = self._samplers.get(stream_id)
            if sampler is not None:
                self._request_alert_wakeup(stream_id, sampler)
                changed = True
        return changed

    def _wait_for_alert_trigger(self, deadline, baseline):
        """Wait on sampler notifications or bounded read-only futures hints."""
        window = session_window(self.clock_datetime())
        now_ns = self.clock_ns()
        probe = baseline is not None and window is not None and window[1] <= now_ns < window[2]
        if not probe:
            return self._alert_wakeup.wait(max(0., deadline-monotonic()))
        while not self._stop.is_set():
            remaining = deadline-monotonic()
            if remaining <= 0:
                return self._alert_wakeup.is_set()
            if self._alert_wakeup.wait(min(.1, remaining)):
                return True
            # Never schedule new work inside the regular maintenance margin.
            if deadline-monotonic() <= .1:
                return self._alert_wakeup.wait(max(0., deadline-monotonic()))
            if self._queue_future_changes(baseline, self._future_probe_markers()):
                return True
        return False

    def _run(self) -> None:
        next_run = monotonic()
        while not self._stop.is_set():
            baseline = None
            if self.shared_runner is not None:
                try:
                    baseline = self._future_probe_markers()
                except Exception:
                    # Optional hint cannot interfere with ordinary refresh.
                    pass
            try:
                self.refresh_once()
                with self._lock:
                    self._last_error.pop("RUNTIME", None)
            except Exception as exc:
                # A transient master/feed/API error must not kill the refresh
                # worker permanently. Keep the runtime observable and retry
                # on the next bounded cadence.
                with self._lock:
                    self._last_error["RUNTIME"] = f"{type(exc).__name__}: {exc}"
            next_run += self.refresh_seconds
            delay = max(0.0, next_run - monotonic())
            if self.shared_runner is not None and delay > 0:
                try:
                    triggered = self._wait_for_alert_trigger(next_run, baseline)
                except Exception:
                    triggered = self._alert_wakeup.wait(max(0., next_run-monotonic()))
                if triggered:
                    if self._stop.is_set():
                        break
                    # At most one extra alert-only cycle between full refreshes.
                    # Avoid starting it when regular maintenance is already due.
                    if next_run-monotonic() > 0.1:
                        try:
                            self._run_expedited_alerts(self._take_alert_wakeups())
                        except Exception:
                            pass
                    delay = max(0.0, next_run-monotonic())
                    if self._stop.wait(delay):
                        break
            elif self._stop.wait(delay):
                break
            if delay == 0.0 and monotonic() - next_run > self.refresh_seconds:
                next_run = monotonic()

    def broker_snapshot_ready(self, stream_id: str = "NIFTY_WEEKLY") -> bool:
        """Return whether one active chain and its spot are ready for broker snapshot capture."""
        key = str(stream_id or "").strip().upper()
        if key not in {item[0] for item in ACTIVE_CHAIN_CONFIGS}:
            return False
        with self._lock:
            if not self._started or self._stopping:
                return False
            feed = self._option_feeds.get(key)
        if feed is None or feed.resolved_universe() is None:
            return False
        universe = feed.resolved_universe()
        return self.spot_feed.last_spot_snapshot(universe.underlying) is not None

    def active_option_tokens(self, stream_id: str, expiry: str) -> frozenset[str]:
        """Read the exact attached universe without a full runtime snapshot or broker call."""
        with self._lock:
            if not self._started or self._stopping:
                return frozenset()
            feed = self._option_feeds.get(stream_id)
            selection = (self._expiry_diagnostics.get(stream_id) or {}).get("selected_expiry")
            tokens = self._universe_tokens.get(stream_id) or ()
        universe = feed.resolved_universe() if feed is not None else None
        if universe is None or selection != expiry or universe.expiry != expiry or set(universe.tokens) != set(tokens):
            return frozenset()
        return frozenset(str(token) for token in tokens)

    def broker_snapshot_context(self, stream_id: str = "NIFTY_WEEKLY") -> tuple[Any, Any]:
        """Return the active IV universe and last spot observation for broker snapshots."""
        key = str(stream_id or "").strip().upper()
        with self._lock:
            feed = self._option_feeds.get(key)
        if feed is None:
            raise RuntimeError(f"IV option feed {key} is not initialized")
        universe = feed.resolved_universe()
        if universe is None:
            raise RuntimeError(f"IV option universe {key} is not resolved")
        spot = self.spot_feed.last_spot_snapshot(universe.underlying)
        if spot is None:
            raise RuntimeError(f"IV spot feed {universe.underlying} is not ready for broker snapshot")
        return universe, spot

    def _worker_health(self, started, stopping, worker, last_refresh, errors, consumer_recovery, runner_snapshot) -> dict:
        worker_alive = bool(worker is not None and worker.is_alive())
        refresh_age_ms = (
            max(0.0, (self.clock_ns() - last_refresh) / 1_000_000)
            if last_refresh is not None else None
        )
        runner_ready = bool(
            isinstance(runner_snapshot, dict)
            and runner_snapshot.get("enabled")
            and runner_snapshot.get("initial_option_bootstrap_done")
        )
        stale_after_ms = max(15_000.0, self.refresh_seconds * 4_000.0)
        refresh_stale = refresh_age_ms is not None and refresh_age_ms > stale_after_ms
        with self._lock:
            oldest_cycle = min(self._active_refresh_cycles, key=self._active_refresh_cycles.get, default=None)
            cycle_started = self._active_refresh_cycles.get(oldest_cycle)
            active_phase = self._active_refresh_phases.get(oldest_cycle)
            last_phase = self._last_refresh_phase
            cycle_duration = self._last_refresh_cycle_duration_ns
            cycle_failed = self._last_refresh_cycle_failed
            telegram_alive = bool(self._telegram_thread and self._telegram_thread.is_alive())
            worker_restarts = dict(self._worker_restarts)
        active_cycle_age_ms = (
            max(0.0, (monotonic_ns() - cycle_started) / 1_000_000)
            if cycle_started is not None else None
        )
        if stopping:
            health_status = "STOPPING"
            health_reason = "Runtime shutdown is in progress"
        elif not started:
            health_status = "STOPPED"
            health_reason = "Runtime has not started"
        elif not runner_ready:
            health_status = "WAITING_FOR_SHARED_FEED"
            health_reason = "Shared Runner or its initial option bootstrap is not ready"
        elif not worker_alive:
            health_status = "ERROR"
            health_reason = "IV refresh worker is not alive"
        elif active_cycle_age_ms is not None and active_cycle_age_ms > stale_after_ms:
            health_status = "DEGRADED"
            health_reason = "IV refresh cycle is still in progress beyond the heartbeat budget"
        elif last_refresh is None:
            health_status = "STARTING"
            health_reason = "Waiting for the first successful refresh"
        elif refresh_stale:
            health_status = "DEGRADED"
            health_reason = "IV refresh heartbeat is stale"
        elif not telegram_alive:
            health_status = "DEGRADED"
            health_reason = "IV Telegram sender worker is not alive"
        elif errors.get("RUNTIME") or errors.get("CLEANUP"):
            health_status = "DEGRADED"
            health_reason = errors.get("RUNTIME") or errors.get("CLEANUP") or "Runtime diagnostic error"
        elif any(errors.get(stream_id) for stream_id, _ in ACTIVE_CHAIN_CONFIGS):
            health_status = "DEGRADED"
            health_reason = "One or more active option chains have a refresh/feed issue"
        elif any(
            item.get("status") in {"RECOVERY_FAILED", "BACKOFF"}
            for item in consumer_recovery.values()
        ):
            health_status = "DEGRADED"
            health_reason = "One or more durable option consumers are failed and awaiting bounded recovery"
        else:
            health_status = "RUNNING"
            health_reason = "Refresh worker and Shared Runner are healthy"
        health = {
            "status": health_status,
            "reason": health_reason,
            "worker_alive": worker_alive,
            "telegram_worker_alive": telegram_alive,
            "worker_restarts": worker_restarts,
            "shared_runner_ready": runner_ready,
            "last_refresh_age_ms": refresh_age_ms,
            "active_refresh_cycle_age_ms": active_cycle_age_ms,
            "active_refresh_phase": active_phase[0] if active_phase else None,
            "active_refresh_phase_age_ms": (
                max(0.0, (monotonic_ns() - active_phase[1]) / 1_000_000)
                if active_phase else None
            ),
            "last_refresh_phase": last_phase,
            "last_refresh_cycle_duration_ms": (
                cycle_duration / 1_000_000 if cycle_duration is not None else None
            ),
            "last_refresh_cycle_failed": cycle_failed,
            "degraded": health_status == "DEGRADED",
        }
        return health

    def dashboard_health(self, runner_snapshot: dict) -> dict:
        """Read-only bounded worker and broker IV diagnostics; no DB or calculation."""
        with self._lock:
            errors = dict(self._last_error)
            health_inputs = (
                self._started, self._stopping, self._thread, self._last_refresh_ns,
                errors, dict(self._consumer_recovery),
            )
            token_counts = {key: len(value) for key, value in self._universe_tokens.items()}
        health = self._worker_health(*health_inputs, runner_snapshot)
        # Distinguish a missing cache record from a missing/failed IV universe.
        # Only bounded predefined states and exception type names leave this
        # endpoint; never publish arbitrary broker exception messages.
        chain_health = {}
        for stream_id, _ in ACTIVE_CHAIN_CONFIGS:
            error = errors.get(stream_id)
            error_code = str(error or "").split(":", 1)[0].strip()
            error_code = error_code[:80] if error_code.isidentifier() else None
            status = (
                "WAITING_FOR_SPOT" if error_code == "WAITING_FOR_SPOT" else
                "LAST_KNOWN_SPOT" if error_code == "USING_LAST_SPOT_FOR_UNIVERSE_ONLY" else
                "REFRESH_FAILED" if error else
                "UNIVERSE_READY" if token_counts.get(stream_id, 0) else "WAITING_FOR_UNIVERSE"
            )
            chain_health[stream_id] = {
                "status": status,
                "universe_contracts": token_counts.get(stream_id, 0),
                "error_code": error_code,
            }
        broker = self.broker_iv_cache.snapshot() if self.broker_iv_cache is not None else {"status": "UNAVAILABLE"}
        # The full cache snapshot is available to internal diagnostics; the
        # dashboard needs only health, coverage and classified failure codes.
        safe_chain_keys = (
            "status", "source", "underlying", "expiry", "expected_contracts", "fresh_contracts",
            "available_contracts", "missing_contracts", "age_ms", "last_attempt_at_ns",
            "last_success_at_ns", "request_in_flight", "consecutive_failures", "response_rows",
            "error_category", "broker_error_code", "error",
            "last_completed_at_ns", "last_request_duration_ms", "capture_interval_ms",
            "in_flight_age_ms", "capture_timestamp_provenance",
            "scheduler_due_lateness_ms", "scheduler_reservations",
        )
        broker = {**broker, "chains": {
            key: {field: value[field] for field in safe_chain_keys if field in value}
            for key, value in broker.get("chains", {}).items()
            if key in {stream_id for stream_id, _ in ACTIVE_CHAIN_CONFIGS}
        }}
        return {"health": health, "chain_health": chain_health, "broker_iv": broker,
                "iv_source_policy": live_iv_source_policy(
                    model_iv_requested=self.model_iv_lane.requested,
                    model_iv_configured=self.model_iv_lane.configured),
                "model_iv": self.model_iv_lane.snapshot(compact=True)}

    def positioning_projection_refs(self, runner_generation):
        """Best-effort references from attached IV projections, not a feed read.

        Neither runtime nor sampler locks are waited on. Validate attachment
        and sampler identity before/after capture to fence ATM/expiry rollover.
        """
        if not self._lock.acquire(blocking=False):
            return None
        try:
            if not self._started or self._stopping:
                return {}
            active = {stream: (self._option_feeds.get(stream), self._samplers.get(stream))
                      for stream, _ in ACTIVE_CHAIN_CONFIGS}
        finally:
            self._lock.release()
        result = {}
        for stream, (feed, sampler) in active.items():
            if feed is None or sampler is None:
                result[stream] = {"status": "WAITING"}
                continue
            identity_reader = getattr(feed, "positioning_attachment_snapshot", None)
            sample_reader = getattr(sampler, "positioning_sample_refs", None)
            if not callable(identity_reader) or not callable(sample_reader):
                result[stream] = {"status": "WAITING"}
                continue
            first = identity_reader()
            if first is None:
                result[stream] = {"status": "BUSY"}
                continue
            started, generation, attachment, universe = first
            if not started or str(generation) != str(runner_generation) or universe is None:
                result[stream] = {"status": "DETACHED"}
                continue
            rows = sample_reader(universe)
            after = identity_reader()
            if rows is None or after is None:
                result[stream] = {"status": "BUSY"}
                continue
            if after[:3] != first[:3] or after[3] is not universe:
                result[stream] = {"status": "DETACHED"}
                continue
            result[stream] = {"status": "CAPTURED", "universe": universe,
                              "attachment": attachment, "samples": rows}
        if not self._lock.acquire(blocking=False):
            return None
        try:
            if not self._started or self._stopping:
                return {}
            for stream, (feed, sampler) in active.items():
                if (self._option_feeds.get(stream) is not feed or self._samplers.get(stream) is not sampler):
                    result[stream] = {"status": "DETACHED"}
            return result
        finally:
            self._lock.release()

    def recover_dead_workers(self) -> bool:
        """Recover confirmed exited workers in place, preserving feed ownership.

        A live but slow worker is never replaced. In particular a live
        Telegram sender may still own a durable outbox claim. A stopped
        runtime must finish cleanup before the application can restart it.
        """
        with self._lifecycle_lock, self._lock:
            if not self._started or self._stopping or self._stop.is_set():
                return False
            changed = False
            for attr, target, name, key in (
                ("_thread", self._run, "iv-skew-flip-universe-refresh", "refresh"),
                ("_telegram_thread", self._run_telegram_notifications,
                 "iv-skew-flip-telegram-outbox", "telegram"),
            ):
                owner = getattr(self, attr)
                if owner is not None and owner.is_alive():
                    continue
                replacement = Thread(target=target, name=name, daemon=True)
                setattr(self, attr, replacement)
                replacement.start()
                self._worker_restarts[key] += 1
                changed = True
            return changed

    def lifecycle_status(self) -> str:
        """Read only the lifecycle flags; no feed, sampler or history snapshot."""
        with self._lock:
            return "STOPPING" if self._stopping else ("RUNNING" if self._started else "STOPPED")

    def snapshot(self) -> dict[str, Any]:
        # Capture one manager view and reuse it in the spot diagnostics. Calling
        # snapshot twice could otherwise report a transient socket retirement
        # between the top-level connection block and the nested spot block.
        manager_snapshot = None
        with self._lock:
            started = self._started
            stopping = self._stopping
            worker = self._thread
            feeds = dict(self._option_feeds)
            samplers = dict(self._samplers)
            errors = dict(self._last_error)
            signals = dict(self._signals)
            early_move = dict(self._early_move)
            last_refresh = self._last_refresh_ns
            last_evaluation = self._last_evaluation_ns
            equity_pressure = dict(self._equity_pressure_last_snapshot)
            equity_pressure_by_underlying = {
                symbol: dict(value) for symbol, value in self._equity_pressure_by_underlying.items()
            }
            basis_analysis = {symbol: dict(value) for symbol, value in self._basis_analysis.items()}
            universe_tokens = {
                stream_id: len(tokens) for stream_id, tokens in self._universe_tokens.items()
            }
            expiry_diagnostics = {
                stream_id: dict(value) for stream_id, value in self._expiry_diagnostics.items()
            }
            consumer_recovery = {
                stream_id: dict(value) for stream_id, value in self._consumer_recovery.items()
            }
        # Feed/sampler snapshots can inspect locks and bounded histories. Build
        # each once per runtime snapshot, then reuse the exact same view in both
        # option_chains and indices to avoid duplicate work/inconsistent reads.
        feed_snapshots = {stream_id: feed.snapshot() for stream_id, feed in feeds.items()}
        sampler_snapshots = {stream_id: sampler.snapshot() for stream_id, sampler in samplers.items()}
        runner_snapshot = (
            self.shared_runner.readiness_snapshot()
            if self.shared_runner is not None
            and callable(getattr(self.shared_runner, "readiness_snapshot", None))
            else (
                self.shared_runner.health_snapshot()
                if self.shared_runner is not None
                and callable(getattr(self.shared_runner, "health_snapshot", None))
                else None
            )
        )
        health = self._worker_health(started, stopping, worker, last_refresh, errors, consumer_recovery, runner_snapshot)
        return {
            "status": "STOPPING" if stopping else ("RUNNING" if started else "STOPPED"),
            "health": health,
            "consumer": "iv-skew-flip",
            "scanner_name": SCANNER_NAME,
            "session_live_notice": self._session_notice_snapshot(),
            "orders_enabled": False,
            "iv_source_policy": live_iv_source_policy(
                model_iv_requested=self.model_iv_lane.requested,
                model_iv_configured=self.model_iv_lane.configured),
            "model_iv": self.model_iv_lane.snapshot(),
            "oi_memory_lane": (self._oi_memory_lane.health() if self._oi_memory_lane is not None else
                               {"checkpoint_status": "PROCESS_MEMORY_ONLY",
                                "checkpoint_error": self._oi_memory_init_error}),
            "market_data_connection": (
                {
                    "isolation": "SHARED_INDEX_MARKET_DATA_RUNNER",
                    "runner": runner_snapshot,
                    "manager_owner": "APPLICATION",
                    "manager": manager_snapshot,
                    "socket_mode": 3,
                    "global_socket_limit": 3,
                    "iv_owns_subscriptions": False,
                    "iv_owns_shared_runner": False,
                }
                if self.shared_runner is not None
                else {
                    "isolation": "SHARED_RUNNER_REQUIRED",
                    "manager_owner": "NONE",
                    "manager": None,
                    "socket_mode": None,
                    "global_socket_limit": 0,
                    "owns_manager": False,
                    "iv_owns_subscriptions": False,
                }
            ),
            "refresh_seconds": self.refresh_seconds,
            "signal_evaluation_seconds": self.evaluation_seconds,
            "last_evaluation_ns": last_evaluation,
            "signals": signals,
            "early_move": early_move,
            "oi_intelligence_by_underlying": self._oi_memory_snapshot(),
            "early_entry_alerts": self._early_entry_alerts.snapshot("NIFTY"),
            "early_entry_alerts_by_underlying": self._early_entry_alerts.snapshot_all(),
            "alert_persistence": ({**self._alert_persistence.health(),
                                    "early_move_retry_pending": len(self._early_move_retry),
                                    "early_move_retry_rejected": self._early_move_retry_rejected}
                                  if self._alert_persistence is not None else {"mode": "INLINE_ISOLATED"}),
            "telegram_delivery": {**self._telegram_delivery,
                                  "worker_alive": bool(self._telegram_thread and self._telegram_thread.is_alive()),
                                  "provider_pause_until_ns": self._telegram_pause_until_ns or None,
                                  "supported_underlyings": ["NIFTY", "BANKNIFTY"],
                                  "by_underlying": dict(self._telegram_delivery_by_underlying)},
            "native_alert_timing": {symbol: dict(value) for symbol, value in self._native_alert_timing.items()},
            "expedited_alert_cycles": self._expedited_alert_cycles,
            "broker_iv": self.broker_iv_cache.snapshot() if self.broker_iv_cache is not None else {
                "status": "UNAVAILABLE", "source": "ANGEL_ONE_OPTION_GREEKS",
                "rest_calls_from_websocket_callback": 0,
            },
            # Telegram alerting is an always-on runtime capability. Credentials
            # control delivery readiness only; they never toggle the feature.
            "telegram_alerts_enabled": True,
            "telegram_configured": bool(str(settings.TELEGRAM_BOT_TOKEN or "").strip() and self._telegram_chat_id()),
            "telegram_configuration": {
                "enabled": True,
                "configured": bool(str(settings.TELEGRAM_BOT_TOKEN or "").strip() and self._telegram_chat_id()),
                "bot_token_present": bool(str(settings.TELEGRAM_BOT_TOKEN or "").strip()),
                "chat_id_present": bool(self._telegram_chat_id()),
                "chat_id_source": "TELEGRAM_CHAT_ID" if str(settings.TELEGRAM_CHAT_ID or "").strip() else (
                    "TELEGRAM_ADMIN_CHAT_IDS" if self._telegram_chat_id() else None
                ),
                "missing": [name for name, present in (
                    ("TELEGRAM_BOT_TOKEN", bool(str(settings.TELEGRAM_BOT_TOKEN or "").strip())),
                    ("TELEGRAM_CHAT_ID_OR_TELEGRAM_ADMIN_CHAT_IDS", bool(self._telegram_chat_id())),
                ) if not present],
            },
            "equity_pressure": {
                **equity_pressure,
                "enabled": self.equity_pressure_enabled,
            },
            "equity_pressure_by_underlying": equity_pressure_by_underlying,
            "spot_feed": (
                self.spot_feed.snapshot(transport_snapshot=manager_snapshot)
                if isinstance(self.spot_feed, IVSpotFeedAdapter)
                else self.spot_feed.snapshot()
            ),
            "index_future_feed": self.future_feed.snapshot(),
            "spot_future_basis": basis_analysis,
            "enabled_streams": [stream_id for stream_id, _ in ACTIVE_CHAIN_CONFIGS],
            "option_chains": {
                stream_id: {
                    "symbol": config.symbol,
                    "expiry_type": expiry_diagnostics.get(stream_id, {}).get("expiry_type", config.expiry_type),
                    "enabled": stream_id in {key for key, _ in ACTIVE_CHAIN_CONFIGS},
                    "status": (
                        "DISABLED_BY_SCOPE" if stream_id not in {key for key, _ in ACTIVE_CHAIN_CONFIGS}
                        else "WAITING_FOR_SPOT"
                    ) if stream_id not in feeds else feed_snapshots[stream_id].get("status", "WAITING"),
                    "option_feed": feed_snapshots[stream_id] if stream_id in feeds else {"status": "DISABLED_BY_SCOPE" if stream_id not in {key for key, _ in ACTIVE_CHAIN_CONFIGS} else "WAITING_FOR_SPOT"},
                    "sampler": sampler_snapshots[stream_id] if stream_id in samplers else {"status": "DISABLED_BY_SCOPE" if stream_id not in {key for key, _ in ACTIVE_CHAIN_CONFIGS} else "WAITING"},
                    "universe_tokens": universe_tokens.get(stream_id, 0),
                    "expiry_selection": expiry_diagnostics.get(stream_id, {}),
                    "durable_consumer_recovery": consumer_recovery.get(stream_id, {"status": "NOT_OBSERVED"}),
                    "error": errors.get(stream_id),
                    "signals": signals.get(stream_id),
                    "early_move": early_move.get(stream_id),
                }
                for stream_id, config in ALL_CHAIN_CONFIGS
            },
            "indices": {
                "NIFTY": {
                    "option_feed": feed_snapshots["NIFTY_WEEKLY"] if "NIFTY_WEEKLY" in feeds else {"status": "WAITING_FOR_SPOT"},
                    "sampler": sampler_snapshots["NIFTY_WEEKLY"] if "NIFTY_WEEKLY" in samplers else {"status": "WAITING"},
                    "universe_tokens": universe_tokens.get("NIFTY_WEEKLY", 0),
                    "error": errors.get("NIFTY_WEEKLY"),
                    "signals": signals.get("NIFTY_WEEKLY"),
                },
                "BANKNIFTY": {
                    "option_feed": feed_snapshots["BANKNIFTY_MONTHLY"] if "BANKNIFTY_MONTHLY" in feeds else {"status": "WAITING_FOR_SPOT"},
                    "sampler": sampler_snapshots["BANKNIFTY_MONTHLY"] if "BANKNIFTY_MONTHLY" in samplers else {"status": "WAITING"},
                    "universe_tokens": universe_tokens.get("BANKNIFTY_MONTHLY", 0),
                    "error": errors.get("BANKNIFTY_MONTHLY"),
                    "signals": signals.get("BANKNIFTY_MONTHLY"),
                },
            },
            "last_refresh_ns": last_refresh,
            "last_error": errors.get("RUNTIME"),
            "cleanup_errors": errors.get("CLEANUP"),
        }

    def stop(self) -> dict[str, Any]:
        with self._lifecycle_lock:
            return self._stop_locked()

    def _stop_locked(self) -> dict[str, Any]:
        self._stop.set()
        self._telegram_wakeup.set()
        self._alert_wakeup.set()
        thread = self._thread
        telegram_thread = self._telegram_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=3.0)
        if telegram_thread is not None and telegram_thread.is_alive():
            telegram_thread.join(timeout=6.0)
        if thread is not None and thread.is_alive():
            # Do not tear down feeds while refresh_once() may still be using
            # them. Keep the runtime registered and allow a later stop retry.
            with self._lock:
                self._stopping = True
            return self.snapshot()
        if telegram_thread is not None and telegram_thread.is_alive():
            # A sender may still be completing an external Telegram request.
            # Do not clear its thread reference or permit restart to clear the
            # stop event while this worker is alive; that could create two
            # concurrent outbox consumers after a slow shutdown.
            with self._lock:
                self._stopping = True
            return self.snapshot()

        # The normal refresh worker is joined above. A direct/manual refresh
        # can still hold the serialized cycle; do not tear down its adapters.
        if not self._refresh_serial_lock.acquire(blocking=False):
            with self._lock:
                self._stopping = True
            return self.snapshot()
        try:
            # Producers are quiesced before closing pending-write admission.
            # A failed drain retains runtime, feeds and spool ownership for OFF retry.
            if self._alert_persistence is not None and (
                    not self._retry_early_move_events() or not self._alert_persistence.stop()):
                with self._lock:
                    self._stopping = True
                    self._last_error["CLEANUP"] = "IV_ALERT_PERSISTENCE_STOP_DRAIN_PENDING"
                return self.snapshot()
            return self._stop_resources_locked()
        finally:
            self._refresh_serial_lock.release()

    def _stop_resources_locked(self) -> dict[str, Any]:
        with self._lock:
            # A reentrant stop from a refresh callback cannot tear down the
            # currently active cycle either.
            active_refresh = bool(self._active_refresh_cycles)
            if active_refresh:
                self._stopping = True
            samplers = tuple(self._samplers.items()) + tuple(self._retired_sampler_handover.items())
            feeds = tuple(self._option_feeds.items())
            equity_feed = self._equity_feed
        if active_refresh:
            return self.snapshot()

        # Try every independently-owned consumer even when another stop fails.
        # Retain all references until every cleanup call succeeds so OFF can retry.
        cleanup_errors: dict[str, str] = {}

        def stop_resource(name: str, resource: Any) -> None:
            try:
                resource.stop()
            except Exception as exc:
                cleanup_errors[name] = f"{type(exc).__name__}: {exc}"

        for name, sampler in samplers:
            stop_resource(f"sampler:{name}", sampler)
            sampler_thread = getattr(sampler, "_thread", None)
            if sampler_thread is not None and sampler_thread.is_alive():
                cleanup_errors[f"sampler:{name}"] = "SHARED_RUNNER_SAMPLER_STOP_TIMEOUT"
            persistence_thread = getattr(sampler, "_persistence_thread", None)
            if persistence_thread is not None and persistence_thread.is_alive() is True:
                cleanup_errors[f"sampler:{name}"] = "IV_PERSISTENCE_WORKER_STOP_TIMEOUT"
            pending_ownership = getattr(sampler, "persistence_pending_ownership", None)
            if callable(pending_ownership) and pending_ownership() is True:
                cleanup_errors.setdefault(
                    f"sampler:{name}",
                    "IV_PERSISTENCE_OWNERSHIP_PENDING",
                )
        if cleanup_errors:
            # A sampler may still own a SQL transaction or a page ACK. Keep
            # all dependent feeds and references until every sampler quiesces.
            with self._lock:
                self._stopping = True
                self._last_error["CLEANUP"] = json.dumps(cleanup_errors, sort_keys=True)
            return self.snapshot()
        # Producer shutdown precedes drain shutdown; never discard an owner
        # when its worker fails to stop.
        for name, attachment in tuple(self._durable_iv_attachments.items()):
            try:
                if not attachment.stop():
                    cleanup_errors[f"iv_spool:{name}"] = "IV_SPOOL_WORKER_STOP_TIMEOUT"
            except Exception as exc:
                cleanup_errors[f"iv_spool:{name}"] = f"{type(exc).__name__}: {exc}"
        if cleanup_errors:
            with self._lock:
                self._stopping = True
                self._last_error["CLEANUP"] = json.dumps(cleanup_errors, sort_keys=True)
            return self.snapshot()
        for name, feed in feeds:
            stop_resource(f"option_feed:{name}", feed)
        stop_resource("spot_feed", self.spot_feed)
        stop_resource("future_feed", self.future_feed)
        if equity_feed is not None:
            stop_resource("equity_feed", equity_feed)
        if self.broker_iv_cache is not None:
            stop_resource("broker_iv", self.broker_iv_cache)
        stop_resource("model_iv", self.model_iv_lane)
        if self._oi_memory_lane is not None:
            try:
                if not self._oi_memory_lane.stop():
                    cleanup_errors["oi_memory_lane"] = "OI_MEMORY_WORKER_STOP_TIMEOUT"
            except Exception as exc:
                cleanup_errors["oi_memory_lane"] = type(exc).__name__
        if self.ai_shadow_lane is not None:
            try:
                self.ai_shadow_lane.stop()
            except Exception:
                # Optional shadow lane never owns any live resource.
                pass

        if self.research_capture is not None:
            try:
                self.research_capture.stop()
            except Exception:
                # Research cannot own or block native resource shutdown.
                pass

        if not cleanup_errors and self.feed_manager is not None and self.close_feed_manager:
            try:
                self.feed_manager.close()
            except Exception as exc:
                cleanup_errors["owned_feed_manager"] = f"{type(exc).__name__}: {exc}"

        if cleanup_errors:
            with self._lock:
                self._stopping = True
                self._last_error["CLEANUP"] = json.dumps(cleanup_errors, sort_keys=True)
            return self.snapshot()

        with self._lock:
            self._started = False
            self._stopping = False
            self._thread = None
            self._telegram_thread = None
            self._last_error.pop("CLEANUP", None)
            self._samplers.clear()
            self._durable_iv_attachments.clear()
            self._retired_sampler_handover.clear()
            self._option_feeds.clear()
            self._equity_feed = None
            self._universe_tokens.clear()
            self._rows_by_stream.clear()
            self._expiry_candidate_cache.clear()
            self._master_expiry_cache.clear()
            self._expiry_diagnostics.clear()
            self._consumer_recovery.clear()
            self._consumer_recovery_attempts.clear()
            self._consumer_recovery_next_ns.clear()
            self._future_contracts = ()
            self._basis_histories.clear()
            self._basis_analysis.clear()
            self._futures_context = FuturesPositioningContext()
            self._signals.clear()
            self._blocked_streams.clear()
            self._session_notice_proofs.clear()
            self._session_notice_reasons.clear()
            self._early_move.clear()
            if self.equity_pressure_enabled and self.equity_basket:
                self._equity_pressure = EquityComponentPressure(
                    tuple(ComponentWeight(item.symbol, item.weight) for item in self.equity_basket)
                )
            self._equity_pressures = {
                symbol: EquityComponentPressure(
                    tuple(ComponentWeight(item.symbol, item.weight) for item in items)
                )
                for symbol, items in self.equity_baskets.items()
            }
            self._equity_pressure_by_underlying = {
                symbol: {
                    "status": "STOPPED", "enabled": True, "signals_allowed": False,
                    "direction": "WAITING", "timeframe_agreement": False, "windows": {},
                }
                for symbol in self.equity_baskets
            }
            self._equity_pressure_last_snapshot = {
                "status": "DISABLED" if not self.equity_pressure_enabled else "STOPPED",
                "signals_allowed": False, "direction": "WAITING",
                "timeframe_agreement": False, "windows": {},
            }
            self._early_move_detectors = {stream_id: IVEarlyMoveDetector() for stream_id, _ in ACTIVE_CHAIN_CONFIGS}
            self._previous_atm_iv_diff.clear()
            self._previous_atm_strike.clear()
            self._last_evaluation_ns = None
            self._last_refresh_ns = None
        for stream_id, config in ACTIVE_CHAIN_CONFIGS:
            watch = getattr(self._early_entry_alerts, "watch", None)
            if callable(watch):
                watch(config.symbol, "RUNTIME_STOPPED", self.clock_ns())
        return self.snapshot()



__all__ = ["IVSkewFlipRuntime"]

