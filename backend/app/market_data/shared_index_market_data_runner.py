"""Isolated live-data runner for the locked NIFTY/BANKNIFTY market universe.

Starts spot + option + futures subscriptions on the existing shared Angel One feed.
It publishes latest tick state for future strategy consumers. Application lifespan starts the live feed; no strategy or order logic is connected.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time as datetime_time
from threading import Condition, Event, RLock, Thread
from typing import Any, Callable, Iterable
from zoneinfo import ZoneInfo

from .instruments import InstrumentMaster
from .shared_index_feed_lifecycle import SharedIndexFeedLifecycle
from .shared_index_market_data_state import SharedIndexMarketDataState
from .shared_index_option_rotation_controller import SharedIndexOptionRotationController
from .shared_index_option_selection import (
    LOCKED_OPTION_CONTRACT_COUNTS,
    LOCKED_OPTION_STRIKE_COUNTS,
    select_locked_index_options,
)
from .shared_index_spot_resolver import resolve_locked_index_spot_descriptors
from .shared_index_option_selection import _parse_expiry
from .shared_index_expiry import classify_index_expiry_dates, listed_index_option_expiries as _expiry_candidates
from .shared_index_derived_iv import SharedIndexDerivedIV
from .shared_index_control_worker import SharedIndexControlWorker
from .shared_index_event_transport import (
    LANES, production_partition_counts, PRODUCTION_CONTINUATION_LIMITS, PRODUCTION_MICROBATCH_LIMITS,
    MarketDataEvent, SharedIndexEventTransport, TransportAdmission,
)
from .shared_index_admission_continuation import AdmissionTicket, DeferredAdmission, DeferredBatchAdmission
from .shared_index_consumer_hub import SharedIndexConsumerHub
from .shared_index_instrument_recovery import SharedIndexInstrumentRecoverySupervisor
from .shared_index_recovery_health import degraded_event_transport_lanes
from .common_strategy_feed import shared_common_auth
from .client import MarketDataClient
from .contracts import InstrumentKey, NormalizedCallbackDisposition


IST = ZoneInfo("Asia/Kolkata")
LOCKED = ("NIFTY", "BANKNIFTY")
EXPECTED_FEED_GROUPS = {
    name: {"index": 1, "future": 1, "option": count}
    for name, count in LOCKED_OPTION_CONTRACT_COUNTS.items()
}
EXPECTED_LOCKED_INSTRUMENT_COUNT = sum(
    group["index"] + group["future"] + group["option"]
    for group in EXPECTED_FEED_GROUPS.values()
)


def _read_cpu_throttling_diagnostics() -> dict[str, Any]:
    for candidate in ("/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/cpu/cpu.stat"):
        try:
            with open(candidate, "r", encoding="utf-8") as handle:
                parsed: dict[str, int] = {}
                for line in handle:
                    parts = line.strip().split()
                    if len(parts) == 2 and parts[1].isdigit():
                        parsed[parts[0]] = int(parts[1])
                if parsed:
                    throttled_usec = parsed.get("throttled_usec", parsed.get("throttled_time", 0) // 1000)
                    return {
                        "available": True,
                        "nr_periods": parsed.get("nr_periods", 0),
                        "throttled_periods": parsed.get("nr_throttled", 0),
                        "throttled_ms": round(throttled_usec / 1000.0, 3),
                    }
        except OSError:
            continue
    return {"available": False, "nr_periods": 0, "throttled_periods": 0, "throttled_ms": 0.0}


def _pipeline_observability_snapshot(
    state: dict[str, Any],
    transport: dict[str, Any],
    consumer_hub: dict[str, Any],
    journal: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Reconcile read-only counters across the shared market-data pipeline.

    These are cumulative stage counters, not a claim that adjacent totals must
    match: events may be in flight, filtered by a consumer, or durably journaled
    but no longer eligible for live-state publication after a universe change.
    """
    lanes = transport.get("lanes", {}) if isinstance(transport, dict) else {}
    consumers = consumer_hub.get("consumers", {}) if isinstance(consumer_hub, dict) else {}
    lane_totals = {
        key: sum(int(value.get(key, 0) or 0) for value in lanes.values() if isinstance(value, dict))
        for key in (
            "accepted", "processed", "in_flight", "queue_depth",
            "overflow_events", "overflow_rejected", "overflow_discarded", "handler_errors",
            "handler_declined", "shutdown_discarded",
            "handler_failure_rejected", "handler_failure_discarded",
            "recovery_rejected", "recovery_discarded", "recovery_attempts",
            "recovery_completed", "recovery_waits", "recovery_start_errors",
            "local_delivery_loss_events",
            "stale_epoch_rejected", "provider_sequence_duplicate_rejected",
            "provider_sequence_exact_duplicate_rejected", "provider_sequence_unverified_duplicate_rejected",
            "provider_sequence_out_of_order_rejected",
        )
    }
    consumer_totals = {
        key: sum(int(value.get(key, 0) or 0) for value in consumers.values() if isinstance(value, dict))
        for key in ("accepted", "processed", "rejected", "errors", "filtered", "replay_rows", "queue_depth", "in_flight")
    }
    lane_statuses = {
        lane: str(value.get("status", "UNKNOWN"))
        for lane, value in lanes.items() if isinstance(value, dict)
    }
    # Use the same ownership classification as readiness and recovery. An
    # enabled transport with a stopped, absent, or unknown lane is degraded,
    # not running. A deliberately disabled transport with only STOPPED lanes
    # still reports STOPPED rather than a spurious operational failure.
    degraded_lanes = (
        sorted(degraded_event_transport_lanes(transport))
        if transport.get("enabled") is True
        else sorted(
            lane for lane, status in lane_statuses.items()
            if status not in {"RUNNING", "STOPPED"}
        )
    )
    durable_admitted = int(state.get("durable_admitted_ticks", 0) or 0)
    live_accepted = int(state.get("accepted_ticks", 0) or 0)
    not_live_published = int(state.get("journaled_not_live_published_ticks", 0) or 0)
    admission_errors = int(state.get("durable_admission_errors", 0) or 0)
    admission_rejected = int(state.get("durable_admission_rejected", 0) or 0)
    failed_consumers = sorted(
        name for name, value in consumers.items()
        if isinstance(value, dict) and value.get("status") == "FAILED"
    )
    consumer_errors = sum(
        int(value.get("errors", 0) or 0)
        for value in consumers.values() if isinstance(value, dict)
    )
    journal_map = journal if isinstance(journal, dict) else {}
    spool_rec = journal_map.get("spool_recorder") if isinstance(journal_map.get("spool_recorder"), dict) else {}
    proc_rec = journal_map.get("recorder") if isinstance(journal_map.get("recorder"), dict) else {}
    storage_source = spool_rec or proc_rec
    per_lane_queue_depth = {
        lane: int(value.get("queue_depth", 0) or 0)
        for lane, value in lanes.items() if isinstance(value, dict)
    }
    per_lane_latency_ms = {
        lane: {
            "callback_to_admission_p50_ms": float(value.get("callback_to_admission_p50_ms", 0.0) or 0.0),
            "callback_to_admission_p95_ms": float(value.get("callback_to_admission_p95_ms", 0.0) or 0.0),
            "callback_to_admission_p99_ms": float(value.get("callback_to_admission_p99_ms", 0.0) or 0.0),
            "queue_wait_p99_ms": float(value.get("queue_wait_p99_ms", 0.0) or 0.0),
            "worker_dispatch_p99_ms": float(value.get("worker_dispatch_p99_ms", 0.0) or 0.0),
            "worker_service_p99_ms": float(value.get("worker_service_p99_ms", 0.0) or 0.0),
        }
        for lane, value in lanes.items() if isinstance(value, dict)
    }
    oldest_transport_age_ms = round(
        max(
            (
                max(int(v.get("oldest_queued_age_ns", 0) or 0), int(v.get("oldest_in_flight_age_ns", 0) or 0))
                for v in lanes.values() if isinstance(v, dict)
            ),
            default=0,
        ) / 1_000_000.0,
        3,
    )
    oldest_storage_age_ms = float(storage_source.get("oldest_pending_age_ms", 0.0) or 0.0)
    durable_obs_count = int(
        storage_source.get("sqlite_committed", 0)
        or journal_map.get("admitted_records", 0)
        or durable_admitted
    )
    recorder_backlog_bytes = int(storage_source.get("sqlite_pending_bytes", 0) or storage_source.get("pending_bytes", 0) or 0)
    storage_degraded = bool(storage_source.get("storage_degraded", False))
    storage_degradation_status = str(storage_source.get("storage_degradation_status") or ("DEGRADED_STORAGE_PRESSURE" if storage_degraded else "HEALTHY"))
    return {
        "status": "DEGRADED" if degraded_lanes or admission_errors or failed_consumers or storage_degraded else (
            "RUNNING" if transport.get("enabled") else "STOPPED"
        ),
        "semantics": "cumulative_stage_counters; in_flight_and_filtering_are_not_loss",
        "transport": {
            **lane_totals,
            "lane_status": lane_statuses,
            "degraded_lanes": degraded_lanes,
            "per_lane_queue_depth": per_lane_queue_depth,
            "per_lane_latency_ms": per_lane_latency_ms,
            "historical_local_loss_lanes": sorted(
                lane for lane, value in lanes.items()
                if isinstance(value, dict) and value.get("local_delivery_loss_events", 0)
            ),
        },
        "state_admission": {
            "accepted_ticks": live_accepted,
            "durable_admitted_ticks": durable_admitted,
            "durable_observation_count": durable_obs_count,
            "admission_errors": admission_errors,
            "admission_rejected": admission_rejected,
            "journaled_not_live_published_ticks": not_live_published,
            "journaled_not_live_published_by_reason": dict(
                state.get("journaled_not_live_published_by_reason", {}) or {}
            ),
        },
        "consumer_hub": {
            **consumer_totals,
            "consumer_count": len(consumers),
            "failed_consumers": failed_consumers,
            "callback_errors": consumer_errors,
        },
        "latency_ms": {
            "callback_to_admission_p50_ms": max((v["callback_to_admission_p50_ms"] for v in per_lane_latency_ms.values()), default=0.0),
            "callback_to_admission_p95_ms": max((v["callback_to_admission_p95_ms"] for v in per_lane_latency_ms.values()), default=0.0),
            "callback_to_admission_p99_ms": max((v["callback_to_admission_p99_ms"] for v in per_lane_latency_ms.values()), default=0.0),
            "queue_wait_p99_ms": max((v["queue_wait_p99_ms"] for v in per_lane_latency_ms.values()), default=0.0),
            "worker_dispatch_p99_ms": max((v["worker_dispatch_p99_ms"] for v in per_lane_latency_ms.values()), default=0.0),
            "durable_ack_p99_ms": float(storage_source.get("append_ack_p99_ms", 0.0) or 0.0),
            "spool_fsync_p99_ms": float(storage_source.get("append_fsync_p99_ms", 0.0) or 0.0),
            "spool_fsync_max_ms": float(storage_source.get("append_fsync_max_ms", 0.0) or 0.0),
            "sqlite_commit_p99_ms": float(storage_source.get("sqlite_commit_p99_ms", 0.0) or 0.0),
            "sqlite_commit_max_ms": float(storage_source.get("sqlite_commit_max_ms", 0.0) or 0.0),
            "checkpoint_duration_ms": float(storage_source.get("wal_checkpoint_last_ms", 0.0) or 0.0),
            "checkpoint_max_ms": float(storage_source.get("wal_checkpoint_max_ms", 0.0) or 0.0),
            "ipc_rtt_p99_ms": float(proc_rec.get("ipc_rtt_p99_ms", 0.0) or 0.0),
            "oldest_pending_observation_age_ms": max(oldest_transport_age_ms, oldest_storage_age_ms),
        },
        "storage": {
            "recorder_backlog_bytes": recorder_backlog_bytes,
            "durable_observation_count": durable_obs_count,
            "storage_degraded": storage_degraded,
            "storage_degradation_status": storage_degradation_status,
        },
        "cpu_throttling": _read_cpu_throttling_diagnostics(),
        "interpretation": {
            "transport_backlog": lane_totals["queue_depth"] + lane_totals["in_flight"],
            "consumer_backlog": consumer_totals["queue_depth"] + consumer_totals["in_flight"],
            "durable_admitted_but_not_live_published": not_live_published,
            "consumer_filtered_rows_are_expected_policy_exclusions": True,
        },
    }


def _lifecycle_universe_complete(lifecycle: dict[str, Any]) -> bool:
    """Confirm subscription ownership without requiring every illiquid option to tick."""
    return bool(
        lifecycle.get("spot_active") is True and int(lifecycle.get("spot_instruments", 0)) == 2
        and lifecycle.get("futures_active") is True and int(lifecycle.get("futures_instruments", 0)) == 2
        and lifecycle.get("options_active") is True
        and int(lifecycle.get("options_instruments", 0)) == sum(
            item["option"] for item in EXPECTED_FEED_GROUPS.values()
        )
    )


def _observed_universe_complete(feed_groups: dict[str, dict]) -> bool:
    """Report whether the observed state contains the full expected contract composition."""
    for underlying in LOCKED:
        if int(feed_groups.get(f"{underlying}:index", {}).get("count", 0)) != 1:
            return False
        if int(feed_groups.get(f"{underlying}:future", {}).get("count", 0)) != 1:
            return False
        options = feed_groups.get(f"{underlying}:option", {})
        if (
            int(options.get("count", 0)) != EXPECTED_FEED_GROUPS[underlying]["option"]
            or int(options.get("ce_count", 0)) != EXPECTED_FEED_GROUPS[underlying]["option"] // 2
            or int(options.get("pe_count", 0)) != EXPECTED_FEED_GROUPS[underlying]["option"] // 2
        ):
            return False
    return True


def _readiness_from_groups(*, running: bool, bootstrap_done: bool,
                           universe_complete: bool, feed_groups: dict[str, dict]) -> dict[str, Any]:
    """Separate core-feed liveness from freshness of every option contract.

    Illiquid options may age without declaring the transport dead. At least one
    observed CE and PE per underlying proves both sides have produced broker
    data. Quote age is diagnostic; consumers validate identity and availability.
    """
    core_groups = ("NIFTY:index", "BANKNIFTY:index", "NIFTY:future", "BANKNIFTY:future")
    core_available = all(
        int(feed_groups.get(key, {}).get("count", 0)) == 1
        for key in core_groups
    )
    core_fresh = all(
        int(feed_groups.get(key, {}).get("count", 0)) == 1
        and int(feed_groups.get(key, {}).get("fresh_count", 0)) == 1
        for key in core_groups
    )
    option_sides = {}
    # The denominator is the selected subscription universe, not contracts
    # that happened to emit a tick. Otherwise a quiet/missing contract vanishes
    # from the denominator and can make a thin chain look fully healthy.
    for underlying in LOCKED:
        expected_contracts_per_side = EXPECTED_FEED_GROUPS[underlying]["option"] // 2
        group = feed_groups.get(f"{underlying}:option", {})
        option_sides[underlying] = {
            "CE": {"fresh": int(group.get("ce_fresh_count", 0)), "total": expected_contracts_per_side},
            "PE": {"fresh": int(group.get("pe_fresh_count", 0)), "total": expected_contracts_per_side},
        }
    # Readiness requires observed broker data on both option sides; quote age
    # remains visible in health diagnostics but cannot block latest-known data.
    option_activity = all(
        int(feed_groups.get(f"{underlying}:option", {}).get(f"{side.lower()}_count", 0)) >= 1
        for underlying in LOCKED for side in ("CE", "PE")
    )
    option_total = sum(side["total"] for sides in option_sides.values() for side in sides.values())
    option_fresh = sum(side["fresh"] for sides in option_sides.values() for side in sides.values())
    option_quote_coverage = {
        "fresh": option_fresh,
        "total": option_total,
        "stale": max(0, option_total - option_fresh),
        "complete": option_total > 0 and option_fresh == option_total,
        "percentage": round(option_fresh * 100.0 / option_total, 1) if option_total else None,
    }
    # This signal is intentionally independent of option bootstrap,
    # subscription coverage, and option quote activity: it answers only
    # whether the runner's NIFTY/BANKNIFTY spot + futures core is live.
    core_market_data_ready = bool(running and core_available)
    ready = bool(
        core_market_data_ready and bootstrap_done and universe_complete and option_activity
    )
    if not running:
        readiness_reason = "RUNNER_STOPPED"
    elif not core_available:
        readiness_reason = "CORE_FEED_DATA_WAITING"
    elif not bootstrap_done:
        readiness_reason = "OPTION_BOOTSTRAP_PENDING"
    elif not universe_complete:
        readiness_reason = "UNIVERSE_INCOMPLETE"
    elif not option_activity:
        readiness_reason = "OPTION_ACTIVITY_BELOW_POLICY"
    else:
        readiness_reason = "READY"
    return {
        "live_data_ready": ready,
        "core_market_data_fresh": core_fresh,
        "core_market_data_available": core_available,
        "core_market_data_ready": core_market_data_ready,
        "option_activity_fresh": option_activity,
        "subscription_universe_complete": bool(universe_complete),
        "option_side_freshness": option_sides,
        "option_quote_coverage": option_quote_coverage,
        "readiness_reason": readiness_reason,
        "readiness_policy": "CORE_SPOT_FUTURE_DATA_AVAILABLE_PLUS_ONE_OBSERVED_QUOTE_PER_OPTION_SIDE",
    }



def _fence_reported_readiness(snapshot: dict, *, generation_current: bool) -> dict:
    """Fence diagnostic readiness without changing latest-known quote policy."""
    readiness = snapshot["readiness"]
    degraded = degraded_event_transport_lanes(snapshot.get("event_transport"))
    readiness["snapshot_consistent"] = generation_current
    readiness["transport_ready"] = not degraded
    readiness["degraded_transport_lanes"] = degraded
    if not generation_current or (snapshot["enabled"] and degraded):
        readiness["live_data_ready"] = False
        readiness["core_market_data_ready"] = False
        readiness["readiness_reason"] = (
            "RUNNER_TRANSITION" if not generation_current else "EVENT_TRANSPORT_DEGRADED"
        )
    coverage = readiness["option_quote_coverage"]
    readiness["data_freshness_status"] = (
        "FRESH" if readiness["core_market_data_fresh"] and coverage["complete"]
        else "PARTIAL" if coverage["fresh"] or readiness["core_market_data_fresh"]
        else "LAST_KNOWN" if readiness["core_market_data_available"] else "WAITING"
    )
    for key in ("live_data_ready", "core_market_data_ready", "readiness_reason"):
        snapshot[key] = readiness[key]
    return snapshot



def choose_locked_expiry(
    rows: Iterable[dict],
    underlying: str,
    *,
    today: date | None = None,
    now: datetime | None = None,
) -> str:
    """Choose the active index expiry, advancing after an actual expiry closes at 15:30 IST."""
    symbol = str(underlying).strip().upper()
    if symbol not in LOCKED:
        raise ValueError("expiry selection is restricted to NIFTY/BANKNIFTY")
    local_now = (now or datetime.now(IST)).astimezone(IST)
    current = today or local_now.date()
    all_dates = _expiry_candidates(rows, symbol)
    expired_today = (
        local_now.date() == current
        and (local_now.hour, local_now.minute) >= (15, 30)
        and current in all_dates
    )
    future_dates = (
        [expiry for expiry in all_dates if expiry > current]
        if expired_today else [expiry for expiry in all_dates if expiry >= current]
    )
    if not future_dates:
        raise LookupError(f"no future option expiries listed for {symbol}")
    # Classify against all dates. Removing expired dates first could wrongly
    # promote a remaining weekly expiry to monthly for NIFTY.
    classification = classify_index_expiry_dates(symbol, all_dates)
    if symbol == "NIFTY":
        # The month-end contract is also the nearest tradable expiry during
        # its expiry week. Do not jump to the next month merely for a label.
        return future_dates[0].isoformat()
    monthly = sorted(expiry for expiry in future_dates if classification.get(expiry) == "MONTHLY")
    if not monthly:
        raise LookupError("no future BANKNIFTY monthly expiry in listed master")
    return monthly[0].isoformat()


@dataclass
class _StartupIngressGate:
    """One startup epoch; workers may dequeue but not mutate until commit."""
    generation: int
    decided: Event = field(default_factory=Event)
    committed: bool = False


class SharedIndexMarketDataRunner:
    """Explicit ON/OFF lifecycle; isolated from application startup and strategy logic."""

    def __init__(self, *, instrument_master: Any | None = None,
                 manager: Any | None = None,
                 publish: Callable[[Any], None] | None = None,
                 observe: Callable[[Any], None] | None = None,
                 admit: Callable[[Any], bool | tuple[bool, int | None]] | None = None,
                 submit_admission: Callable[[Any], AdmissionTicket] | None = None,
                 submit_batch_admission: Callable[[tuple[Any, ...]], AdmissionTicket] | None = None,
                 submit_sync_batch_admission: Callable[[tuple[Any, ...]], AdmissionTicket] | None = None,
                 backlog_batch_only: bool = False,
                 rotation_thresholds: dict[str, float] | None = None,
                 cooldown_seconds: float = 1.0,
                 clock=None,
                 recovery_snapshot_provider: Callable[[Any], dict[str, Any]] | None = None,
                 capture_admission_roster: bool = False,
                 admission_roster_dictionary=None):
        if admission_roster_dictionary is not None and not capture_admission_roster:
            raise ValueError("descriptor dictionary requires admission roster capture")
        self._admission_roster_dictionary = admission_roster_dictionary
        self.instrument_master = instrument_master or InstrumentMaster()
        self.state = SharedIndexMarketDataState(publish=publish, observe=observe, admit=admit, submit_admission=submit_admission, submit_batch_admission=submit_batch_admission, submit_sync_batch_admission=submit_sync_batch_admission, capture_admission_roster=capture_admission_roster)
        self.derived_iv = SharedIndexDerivedIV()
        self.lifecycle = SharedIndexFeedLifecycle(manager=manager, record_callback=self._on_record)
        # Reuse the existing shared Angel auth session for read-only FULL quote
        # snapshots. Tests/custom managers may inject a snapshot provider; no
        # second login or WebSocket owner is created by recovery.
        shared_auth = shared_common_auth() if manager is None else None
        self._recovery_market_data_client = (
            MarketDataClient(auth=shared_auth, max_retries=0)
            if shared_auth is not None and recovery_snapshot_provider is None
            else None
        )
        snapshot_provider = recovery_snapshot_provider or (
            self._snapshot_recovery_quote if self._recovery_market_data_client is not None else None
        )
        self._instrument_recovery = SharedIndexInstrumentRecoverySupervisor(
            descriptor_for_key=self.lifecycle.descriptor_for_key,
            snapshot_provider=snapshot_provider,
            resubscribe=self.lifecycle.resubscribe_instrument,
            min_snapshot_interval_seconds=1.05,
        )
        # Explicit opt-in can be enabled only after shadow qualification.
        # Never substitute intelligence for the existing durable admission.
        from .market_intelligence_live import configured_mode
        self._market_intelligence_mode = configured_mode()
        self._market_intelligence_lane = None
        # Separate qualification switch; unchanged default, no silent fallback.
        from os import environ
        self.primary_live_enabled = (environ.get("ALGO_PRIMARY_LIVE_ISOLATION") == "1"
                                     and self._market_intelligence_mode == "enforce")
        self._primary_live = None
        self._primary_ingress_lock = RLock()
        self._empty_primary_state = SharedIndexMarketDataState(publish_shared_cache=False) if self.primary_live_enabled else None
        # Canonical records leave the socket callback quickly and enter three
        # bounded, lane-isolated keyed worker pools before touching live state.
        self._event_transport = SharedIndexEventTransport(
            self._process_market_data_event,
            partition_counts=production_partition_counts(continuation_admission=submit_admission is not None),
            keyed_dispatch=True,
            continuation_limits=PRODUCTION_CONTINUATION_LIMITS if submit_admission is not None else None,
            batch_handler=self._process_market_data_batch if submit_batch_admission is not None else None,
            synchronous_batch_handler=self._process_market_data_batch if submit_sync_batch_admission is not None else None,
            microbatch_limits=PRODUCTION_MICROBATCH_LIMITS if (submit_batch_admission is not None or submit_sync_batch_admission is not None) else None,
            backlog_batch_only=backlog_batch_only,
            on_sequence_gap=self._instrument_recovery.request,
            on_sequence_observation=self._on_sequence_observation,
            on_ingress_accepted=self._offer_primary_ingress if self.primary_live_enabled else None,
        )
        self._consumer_hub = SharedIndexConsumerHub()
        thresholds = rotation_thresholds or {"NIFTY": 20.0, "BANKNIFTY": 50.0}
        controller_kwargs = {
            "lifecycle": self.lifecycle,
            "instrument_rows": lambda: tuple(self._rows),
            "expiry_for": self._expiry_for,
            "thresholds": thresholds,
            "cooldown_seconds": cooldown_seconds,
        }
        if clock is not None:
            controller_kwargs["clock"] = clock
        self.rotation = SharedIndexOptionRotationController(**controller_kwargs)
        self._lock = RLock()
        # Lifecycle transitions remain serialized by the runner lock. Broker
        # ingress must never wait behind contract rotation / broker SDK I/O.
        # Lock order is lifecycle -> ingress only; callbacks never take the
        # lifecycle lock, and the drain wait holds neither lifecycle nor SDK locks.
        self._callback_condition = Condition(self._lock)
        self._ingress_condition = Condition(RLock())
        self._ingress_generation: int | None = None
        self._startup_ingress: _StartupIngressGate | None = None
        self._callbacks_inflight = 0
        self._ingress_drain_timeout_seconds = 5.0
        self._stopping = False
        self._rows: tuple[dict, ...] = ()
        self._running = False
        self._start_error: str | None = None
        self._started_at: str | None = None
        self._bootstrap_options_done = False
        self._bootstrap_inflight = False
        self._bootstrap_attempts = 0
        self._bootstrap_last_error: str | None = None
        self._bootstrap_started_at: str | None = None
        self._bootstrap_completed_at: str | None = None
        self._spot_records: dict[str, Any] = {}
        self._futures_expiries: dict[str, str] = {}
        self._option_expiry_selection: dict[str, dict[str, Any]] = {}
        self._futures_selection_date: date | None = None
        self._futures_selection_after_close: bool | None = None
        self._futures_selection_cache: dict[str, dict] = {}
        self._master_refresh_interval_seconds = 24 * 60 * 60.0
        # Failed refreshes retry on a bounded short interval, not the full 24h cadence.
        self._master_refresh_retry_delay_seconds = 60.0
        self._master_refresh_started_at = 0.0
        self._master_refresh_inflight = False
        self._master_last_refresh_at: str | None = None
        self._master_refresh_error: str | None = None
        self._run_generation = 0
        self._master_refresh_generation: int | None = None
        self._control_worker = SharedIndexControlWorker(self._process_control_batch)
        self._control_worker_stopped = Event()
        self._control_worker_stopped.set()

    @staticmethod
    def choose_nearest_future(
        rows: Iterable[dict],
        underlying: str,
        *,
        today: date | None = None,
        now: datetime | None = None,
    ) -> dict:
        symbol = str(underlying).strip().upper()
        if symbol not in LOCKED:
            raise ValueError("futures selection is restricted to NIFTY/BANKNIFTY")
        local_now = (now or datetime.now(IST)).astimezone(IST)
        current = today or local_now.date()
        parsed_candidates = []
        for row in rows:
            if (str(row.get("exch_seg", "")).strip().upper() != "NFO"
                    or str(row.get("name", "")).strip().upper() != symbol
                    or str(row.get("instrumenttype", "")).strip().upper() != "FUTIDX"):
                continue
            try:
                expiry = _parse_expiry(row.get("expiry"))
            except (TypeError, ValueError):
                continue
            token = str(row.get("token", "")).strip()
            trading_symbol = str(row.get("symbol", "")).strip()
            if token and trading_symbol:
                parsed_candidates.append((expiry, token, trading_symbol, row))
        all_dates = {item[0] for item in parsed_candidates}
        expired_today = (
            local_now.date() == current
            and (local_now.hour, local_now.minute) >= (15, 30)
            and current in all_dates
        )
        candidates = [
            item for item in parsed_candidates
            if (item[0] > current if expired_today else item[0] >= current)
        ]
        if not candidates:
            raise LookupError(f"no active NFO FUTIDX contract listed for {symbol}")
        expiry, token, trading_symbol, row = min(candidates, key=lambda item: item[0])
        return {"underlying": symbol, "expiry": expiry.isoformat(), "token": token,
                "symbol": trading_symbol, "lot_size": row.get("lotsize")}

    def _expiry_for(self, underlying: str) -> str:
        return choose_locked_expiry(self._rows, underlying, now=datetime.now(IST))

    @staticmethod
    def _build_option_expiry_selection(rows: Iterable[dict], *, now: datetime | None = None) -> dict[str, dict[str, Any]]:
        """Resolve the locked option expiry families from the instrument master, without spot data."""
        selected_at = (now or datetime.now(IST)).astimezone(IST)
        result: dict[str, dict[str, Any]] = {}
        for underlying in LOCKED:
            try:
                selected = choose_locked_expiry(rows, underlying, now=selected_at)
                family = classify_index_expiry_dates(underlying, _expiry_candidates(rows, underlying))[_parse_expiry(selected)]
                result[underlying] = {
                    "status": "SELECTED",
                    "selected_expiry": selected,
                    "expiry_type": family,
                    "selection_date": selected_at.date().isoformat(),
                    "source": "ANGEL_ONE_INSTRUMENT_MASTER",
                    "spot_required": False,
                }
            except Exception as exc:
                result[underlying] = {
                    "status": "UNAVAILABLE",
                    "selected_expiry": None,
                    "expiry_type": None,
                    "selection_date": selected_at.date().isoformat(),
                    "source": "ANGEL_ONE_INSTRUMENT_MASTER",
                    "spot_required": False,
                    "reason": f"{type(exc).__name__}: {exc}"[:160],
                }
        return result

    def _spot_freshness_snapshot(self, spot_records: dict[str, Any], now_ns: int) -> dict[str, dict[str, Any]]:
        """Evaluate each index spot independently; never substitute one index for the other."""
        result: dict[str, dict[str, Any]] = {}
        for underlying in LOCKED:
            record = spot_records.get(underlying)
            if record is None:
                result[underlying] = {
                    "status": "WAITING_FOR_TICK", "fresh": False,
                    "price": None, "timestamp_ns": None, "age_seconds": None,
                    "max_age_seconds": getattr(self.state, "max_age_ns", 5_000_000_000) / 1_000_000_000,
                }
                continue
            age_ns = now_ns - int(record.timestamp_ns)
            fresh = -1_000_000_000 <= age_ns <= 5_000_000_000
            result[underlying] = {
                "status": "LIVE" if fresh else "LAST_KNOWN",
                "available": True,
                "fresh": fresh,
                "price": record.ltp,
                "timestamp_ns": record.timestamp_ns,
                "age_seconds": round(max(0, age_ns) / 1_000_000_000, 3),
            }
        return result

    @staticmethod
    def _option_bootstrap_status_snapshot(
        bootstrap_done: bool,
        spot_freshness: dict[str, dict[str, Any]],
        *,
        inflight: bool = False,
        last_error: str | None = None,
        attempts: int = 0,
    ) -> dict[str, dict[str, Any]]:
        result = {}
        for underlying in LOCKED:
            if bootstrap_done:
                status = "SUBSCRIBED"
            elif inflight:
                status = "RUNNING"
            elif last_error:
                status = "FAILED"
            else:
                spot_snapshot = spot_freshness.get(underlying, {})
                spot_available = bool(
                    spot_snapshot.get("available", False)
                    or spot_snapshot.get("status") in {"LIVE", "LAST_KNOWN"}
                )
                status = "READY_FOR_BOOTSTRAP" if spot_available else "WAITING_FOR_SPOT_DATA"
            result[underlying] = {
                "status": status,
                "expiry_policy": "NEAREST_LISTED" if underlying == "NIFTY" else "MONTHLY",
                "signals_allowed": False,
                "attempts": attempts,
                "last_error": last_error,
            }
        return result

    def _schedule_master_refresh(self) -> bool:
        """Refresh instrument master off tick callback and publish complete snapshots only."""
        import time
        with self._lock:
            if not self._running or self._master_refresh_inflight:
                return False
            # If option bootstrap is still incomplete, retry master refresh
            # on the bounded recovery cadence instead of waiting a full day.
            refresh_interval = (
                self._master_refresh_retry_delay_seconds
                if (not self._bootstrap_options_done or self._master_refresh_error is not None)
                else self._master_refresh_interval_seconds
            )
            if time.monotonic() - self._master_refresh_started_at < refresh_interval:
                return False
            self._master_refresh_inflight = True
            generation = self._run_generation
            self._master_refresh_generation = generation
            self._master_refresh_started_at = time.monotonic()

        def worker():
            try:
                refreshed = tuple(self.instrument_master.download(force=True))
                if not refreshed:
                    raise LookupError("refreshed instrument master was empty")
                # Reject partial snapshots before publishing: each locked index
                # must retain its required expiry family and active futures contract.
                for underlying in LOCKED:
                    choose_locked_expiry(refreshed, underlying)
                    self.choose_nearest_future(refreshed, underlying)
                refreshed_expiries = self._build_option_expiry_selection(refreshed)
                with self._lock:
                    # Guard publication and contract rotations against OFF/restart.
                    if not self._running or generation != self._run_generation:
                        return
                    self._rows = refreshed
                    self._option_expiry_selection = refreshed_expiries
                    # A refreshed master may contain a corrected contract list.
                    self._futures_selection_date = None
                    self._futures_selection_after_close = None
                    self._futures_selection_cache.clear()
                    self._master_last_refresh_at = datetime.now(IST).isoformat()
                    self._master_refresh_error = None
                    spots = self._spot_records_snapshot()
                    options_ready = self._bootstrap_options_done
                    if options_ready:
                        for underlying in LOCKED:
                            record = spots.get(underlying)
                            if record is not None and record.ltp is not None:
                                self.rotation._rotate(underlying, float(record.ltp))
                        self._check_futures_rollover()
                        self._sync_state_universe()
            except Exception as exc:
                with self._lock:
                    # An obsolete worker must not publish into a later ON epoch.
                    if self._running and generation == self._run_generation:
                        self._master_refresh_error = f"{type(exc).__name__}: {exc}"[:200]
                        # Back off transient failures while preserving the successful-refresh cadence.
                        self._master_refresh_started_at = __import__("time").monotonic()
            finally:
                with self._lock:
                    if self._master_refresh_generation == generation:
                        self._master_refresh_inflight = False
                        self._master_refresh_generation = None

        refresh_worker = Thread(
            target=worker,
            name="shared-index-master-refresh",
            daemon=True,
        )
        try:
            refresh_worker.start()
        except Exception as exc:
            # A failed Thread.start() never enters worker.finally. Release the
            # refresh admission explicitly so a later live tick can retry.
            with self._lock:
                if self._master_refresh_generation == generation:
                    self._master_refresh_inflight = False
                    self._master_refresh_generation = None
                    self._master_refresh_error = (
                        f"{type(exc).__name__}: master refresh worker start failed: {exc}"
                    )[:200]
                    self._master_refresh_started_at = time.monotonic()
            return False
        return True

    def _spot_records_snapshot(self) -> dict[str, Any]:
        """Copy the two-entry spot mailbox without waiting for broker I/O."""
        with self._ingress_condition:
            return dict(self._spot_records)

    def _check_option_expiry_rollover(self) -> tuple[str, ...]:
        """Roll an expired option family on the first fresh spot tick, even without ATM movement."""
        with self._lock:
            if not self._running or not self._bootstrap_options_done:
                return ()
            now = datetime.now(IST)
            today = now.date()
            descriptors = self.lifecycle.option_descriptors()
            spots = self._spot_records_snapshot()
            completed = []
            for underlying in LOCKED:
                active_expiries = {
                    _parse_expiry(descriptor.expiry)
                    for descriptor in descriptors
                    if descriptor.underlying == underlying and descriptor.expiry
                }
                if not active_expiries:
                    continue
                # Do not roll today's expiry before its 15:30 IST close.
                latest_active = max(active_expiries)
                if latest_active > today or (
                    latest_active == today and (now.hour, now.minute) < (15, 30)
                ):
                    continue
                target_expiry = self._expiry_for(underlying)
                if active_expiries == {_parse_expiry(target_expiry)}:
                    continue
                spot = spots.get(underlying)
                if spot is not None and spot.ltp is not None:
                    if self.rotation._rotate(underlying, float(spot.ltp)):
                        completed.append(underlying)
            if completed:
                self._sync_state_universe()
                self._option_expiry_selection = self._build_option_expiry_selection(self._rows, now=now)
            return tuple(completed)

    def _check_futures_rollover(self) -> tuple[str, ...]:
        """Roll expired index futures without dropping the current subscription first."""
        with self._lock:
            try:
                from .common_strategy_feed import CommonStrategyMarketFeed
                replacements = []
                expiry_updates = {}
                local_now = datetime.now(IST)
                selection_date = local_now.date()
                after_close = local_now.time() >= datetime_time(15, 30)
                if (
                    self._futures_selection_date != selection_date
                    or self._futures_selection_after_close != after_close
                ):
                    self._futures_selection_cache = {
                        underlying: self.choose_nearest_future(self._rows, underlying, today=selection_date)
                        for underlying in LOCKED
                    }
                    self._futures_selection_date = selection_date
                    self._futures_selection_after_close = after_close
                for underlying in LOCKED:
                    selected = self._futures_selection_cache[underlying]
                    if self._futures_expiries.get(underlying) == selected["expiry"]:
                        continue
                    raw_lot = selected["lot_size"]
                    lot_size = int(float(raw_lot)) if raw_lot else None
                    replacements.append(CommonStrategyMarketFeed.descriptor(
                        exchange="NFO", token=selected["token"], symbol=selected["symbol"],
                        instrument_type="future", segment="NFO", expiry=selected["expiry"],
                        lot_size=lot_size, underlying=underlying,
                    ))
                    expiry_updates[underlying] = selected["expiry"]
                if not replacements:
                    return ()
                # Keep unchanged underlying's existing future descriptor alongside replacements.
                futures_manager = self.lifecycle._futures_feed.manager
                current_futures = [
                    descriptor for key in self.lifecycle._futures_keys
                    if (descriptor := futures_manager.registry.get(key)) is not None
                    and descriptor.underlying not in expiry_updates
                ]
                self.lifecycle.rotate_futures(tuple(current_futures + replacements))
                self._futures_expiries.update(expiry_updates)
                self._sync_state_universe()
                # Clear only rollover-specific errors; preserve unrelated
                # bootstrap/startup diagnostics until their own recovery succeeds.
                if self._start_error and self._start_error.startswith("Futures rollover:"):
                    self._start_error = None
                return tuple(expiry_updates)
            except Exception as exc:
                with self._lock:
                    self._start_error = f"Futures rollover: {type(exc).__name__}: {exc}"[:240]
                return ()

    def _bootstrap_options(self) -> bool:
        # Bootstrap once both underlyings have independent valid broker spot
        # observations. Their age is diagnostic only; neither index may stand
        # in for the other when resolving its own ATM option window.
        with self._lock:
            if self._bootstrap_options_done or self._bootstrap_inflight:
                return False
            spots = self._spot_records_snapshot()
            if set(spots) != set(LOCKED):
                return False
            now_ns = __import__("time").time_ns()
            if any(record.timestamp_ns - now_ns > 1_000_000_000
                   for record in spots.values()):
                return False
            self._bootstrap_inflight = True
            self._bootstrap_attempts += 1
            self._bootstrap_last_error = None
            self._bootstrap_started_at = datetime.now(IST).isoformat()
            generation = self._run_generation
            rows = self._rows
            spot_prices = {underlying: float(record.ltp) for underlying, record in spots.items()}
        try:
            from .common_strategy_feed import CommonStrategyMarketFeed
            descriptors = []
            for underlying in LOCKED:
                expiry = choose_locked_expiry(rows, underlying, now=datetime.now(IST))
                family = classify_index_expiry_dates(underlying, _expiry_candidates(rows, underlying))[_parse_expiry(expiry)]
                selected = select_locked_index_options(
                    rows, underlying=underlying, expiry=expiry,
                    spot_price=spot_prices[underlying],
                )
                descriptors.extend(CommonStrategyMarketFeed.descriptor(
                    exchange="NFO", token=contract.token, symbol=contract.trading_symbol,
                    instrument_type="option", segment="NFO", expiry=contract.expiry,
                    strike=contract.strike, option_type=contract.option_type,
                    lot_size=contract.lot_size, underlying=contract.underlying,
                    expiry_type=family,
                ) for contract in selected.contracts)
            with self._lock:
                if not self._running or generation != self._run_generation or not self._bootstrap_inflight:
                    return False
                self.lifecycle.start_options(tuple(descriptors))
                self._sync_state_universe()
                self._start_error = None
                self._bootstrap_options_done = True
                self._option_expiry_selection = self._build_option_expiry_selection(rows)
                self._bootstrap_inflight = False
                self._bootstrap_last_error = None
                self._bootstrap_completed_at = datetime.now(IST).isoformat()
            return True
        except Exception as exc:
            with self._lock:
                if generation == self._run_generation:
                    self._start_error = f"{type(exc).__name__}: {exc}"[:240]
                    self._bootstrap_last_error = f"{type(exc).__name__}: {exc}"[:240]
                    self._bootstrap_inflight = False
            return False

    def _sync_state_universe(self) -> None:
        # Bound tick-state keys to the currently owned contracts after rotations.
        # Cache entries for retired strikes must not consume the 50-key cap.
        lane = getattr(self,"_market_intelligence_lane",None)
        if self._admission_roster_dictionary is None:
            self.state.retain_instruments(self.lifecycle.active_keys())
        else:
            # Register before publishing the new roster to either lane.
            descriptors = self.lifecycle.active_descriptor_roster()
            digest = self._admission_roster_dictionary.register(descriptors)
            self.state.retain_instruments(tuple(item.key for item in descriptors),
                                          descriptor_sha256=digest)
        primary = getattr(self,"_primary_live",None)
        if primary is not None or lane is not None:
            try:
                descriptors = self.lifecycle.active_descriptor_roster()
                with self._primary_ingress_lock:
                    if primary is not None:
                        primary.configure(self._run_generation,descriptors)
                    if lane is not None:
                        lane.configure(self._run_generation,descriptors)
            except Exception:
                if primary is not None:
                    primary.fence("PRIMARY_ROSTER_UNAVAILABLE")
                if lane is not None:
                    lane.fence("INTELLIGENCE_ROSTER_UNAVAILABLE")

    def _process_control_batch(self, records: dict[str, Any], generation: int) -> None:
        """Run contract selection and subscription maintenance away from broker callbacks."""
        with self._lock:
            if not self._running or generation != self._run_generation:
                return
        # Instrument-master I/O is admitted from the control plane only. The
        # refresh itself has its own generation fence and bounded retry cadence.
        self._schedule_master_refresh()
        self._bootstrap_options()
        with self._lock:
            if not self._running or generation != self._run_generation or not self._bootstrap_options_done:
                return
            for underlying in LOCKED:
                record = records.get(underlying)
                if record is None:
                    continue
                if self.rotation.on_record(record):
                    self._sync_state_universe()
            if self.rotation.flush_due():
                self._sync_state_universe()
            self._check_option_expiry_rollover()
            self._check_futures_rollover()

    def _on_record(self, record) -> NormalizedCallbackDisposition | None:
        """Enqueue a canonical observation; never wait for state or SQLite here."""
        with self._ingress_condition:
            generation = self._ingress_generation
            if generation is None:
                gate = self._startup_ingress
                if gate is None or gate.decided.is_set():
                    return NormalizedCallbackDisposition.OWNER_INACTIVE_REJECTED
                # The existing bounded transport owns these first frames.
                # Admission is non-blocking even if subscribe calls inline.
                generation = gate.generation
            self._callbacks_inflight += 1
        try:
            # The event transport preserves one FIFO per instrument while
            # isolating Spot, Options and Futures queue/worker capacity.
            outcome = self._event_transport.enqueue_result(record, owner_generation=generation)
            if outcome is TransportAdmission.EXACT_DUPLICATE_REJECTED:
                return NormalizedCallbackDisposition.EXACT_DUPLICATE_REJECTED
            if outcome is TransportAdmission.LANE_FENCED:
                if getattr(self, "primary_live_enabled", False) and self.state.durable_admission_failed():
                    if self._ingress_generation == generation:
                        with self._primary_ingress_lock:
                            if self._ingress_generation == generation:
                                primary = self._primary_live
                                intelligence = self._market_intelligence_lane
                                if primary is not None and intelligence is not None:
                                    try:
                                        if not primary.offer(record, generation):
                                            intelligence.fence("PRIMARY_LIVE_NOT_ADMITTED")
                                        elif not intelligence.offer(record, generation):
                                            primary.fence("SHARED_INTELLIGENCE_NOT_ADMITTED")
                                    except Exception:
                                        primary.fence("PRIMARY_INGRESS_ERROR")
                                        intelligence.fence("PRIMARY_INGRESS_ERROR")
                    return NormalizedCallbackDisposition.LANE_FENCED_REJECTED
                primary = getattr(self,"_primary_live",None)
                if primary is not None:
                    primary.fence("MARKET_INGRESS_LANE_FENCED")
                lane = getattr(self,"_market_intelligence_lane",None)
                if lane is not None:
                    lane.fence("MARKET_INGRESS_FENCED")
                return NormalizedCallbackDisposition.LANE_FENCED_REJECTED
            if outcome is TransportAdmission.REJECTED:
                primary = getattr(self,"_primary_live",None)
                if primary is not None:
                    primary.fence("MARKET_INGRESS_REJECTED")
                lane = getattr(self,"_market_intelligence_lane",None)
                if lane is not None:
                    lane.fence("MARKET_INGRESS_REJECTED")
                return NormalizedCallbackDisposition.ADMISSION_REJECTED
            if outcome is not TransportAdmission.ACCEPTED:
                # Surface bounded-transport rejection to the existing callback
                # error counters; never report a dropped normalized event as delivered.
                raise RuntimeError("shared index event transport rejected a normalized observation")
            # Independent shadow ingress: queue admission != durable ACK. This
            # executes after successful transport enqueue and before the
            # recorder ticket continuation; the recorder path is unchanged.
            lane = getattr(self,"_market_intelligence_lane",None)
            if lane is not None and not getattr(self,"primary_live_enabled",False):
                try:
                    lane.offer(record,generation)
                except Exception:
                    lane.fence("INTELLIGENCE_OFFER_FAILED")
        finally:
            with self._ingress_condition:
                self._callbacks_inflight -= 1
                if self._callbacks_inflight == 0:
                    self._ingress_condition.notify_all()

    def _startup_ingress_committed(self, generation: int) -> bool:
        # Do not hold ingress, transport, or lifecycle locks while waiting.
        # The gate is installed before subscribing, and cannot be replaced
        # until all workers from the previous epoch have drained.
        gate = self._startup_ingress
        if gate is None or gate.generation != generation:
            return True
        gate.decided.wait()
        return gate.committed

    def _process_market_data_event(self, event: MarketDataEvent) -> bool | DeferredAdmission:
        """Run the existing state/journal semantics on the instrument partition worker."""
        if not self._startup_ingress_committed(event.owner_generation):
            return False
        admission = self.state.begin_record(event.record)
        if isinstance(admission, DeferredAdmission):
            def resume(fence_reason: str | None) -> bool:
                return self._finish_market_data_event(event, admission.resume(fence_reason))
            return DeferredAdmission(admission.ticket, resume)
        return self._finish_market_data_event(event, admission)

    def _process_market_data_batch(self, events: tuple[MarketDataEvent, ...]) -> tuple[bool, ...] | DeferredBatchAdmission:
        if events and not self._startup_ingress_committed(events[0].owner_generation):
            return (False,) * len(events)
        admission = self.state.begin_batch(tuple(event.record for event in events))
        if isinstance(admission, DeferredBatchAdmission):
            def resume_one(index: int, fence_reason: str | None) -> bool:
                accepted = admission.resume_one(index, fence_reason)
                if not admission.admitted[index]:
                    return False
                return self._finish_market_data_event(events[index], accepted)
            return DeferredBatchAdmission(admission.ticket, admission.admitted, resume_one)
        if self.state.durable_admission_failed():
            raise RuntimeError("shared index durable microbatch admission failed; lane fenced")
        return admission

    def _finish_market_data_event(self, event: MarketDataEvent, accepted: bool) -> bool:
        record = event.record
        if not accepted:
            if self.state.durable_admission_failed():
                # A spool/durable-recorder fault is a lane-integrity failure.
                # Raise into the event transport so this lane is fenced rather
                # than silently continuing after an unjournaled observation.
                raise RuntimeError("shared index durable admission failed; lane fenced")
            return False
        # The state layer returns the exact cursor allocated by the durable
        # journal for this record. Consume it by record identity: partition
        # workers can complete concurrently, so a shared "last sequence"
        # would associate another instrument's cursor with this delivery.
        journal_sequence = self.state.take_admission_sequence(record)
        # Non-blocking fan-out isolates every registered scanner consumer.
        self._consumer_hub.publish(record, journal_sequence=journal_sequence)
        if getattr(self,"primary_live_enabled",False):
            return True
        return self._publish_control_spot(record,event.owner_generation)

    def _publish_control_spot(self, record, generation):
        if getattr(record, "instrument_type", None) is None or getattr(record.instrument_type, "value", "") != "index":
            return True
        underlying = str(getattr(record, "underlying", "") or "").strip().upper()
        if underlying not in LOCKED or record.ltp is None:
            return True
        with self._ingress_condition:
            # Only the committed ingress epoch may publish live control.
            # Durable observations may complete during OFF, but cannot
            # repopulate spot state or schedule work in a new generation.
            if self._ingress_generation != generation or self._ingress_generation is None:
                return True
            previous = self._spot_records.get(underlying)
            if previous is not None and record.timestamp_ns < previous.timestamp_ns:
                # Delayed observations still reach history and consumers.
                # They must never regress the live ATM/control high-water mark.
                return True
            self._spot_records[underlying] = record
            # The control mailbox is bounded and releases its lock before
            # executing the callback. Atomic with the OFF ingress fence.
            self._control_worker.submit(underlying, record, generation)
        return True

    def _offer_primary_ingress(self,event):
        # Startup transport frames stay recorder-owned until both live lanes
        # and the startup roster are committed. An old lane cannot fence its
        # replacement during the interval between the two worker starts.
        if self._ingress_generation != event.owner_generation:
            return
        with self._primary_ingress_lock:
            if self._ingress_generation != event.owner_generation:
                return
            primary = self._primary_live
            intelligence = self._market_intelligence_lane
            if primary is None or intelligence is None:
                return  # startup has not committed its scanner roster
            try:
                if event.sequence_status == "GAP":
                    primary.fence("PRIMARY_PROVIDER_SEQUENCE_GAP")
                    intelligence.fence("PRIMARY_PROVIDER_SEQUENCE_GAP")
                    return
                if not primary.offer(event.record,event.owner_generation):
                    intelligence.fence("PRIMARY_LIVE_NOT_ADMITTED")
                    return
                if not intelligence.offer(event.record,event.owner_generation):
                    primary.fence("SHARED_INTELLIGENCE_NOT_ADMITTED")
            except Exception:
                primary.fence("PRIMARY_INGRESS_ERROR")
                intelligence.fence("PRIMARY_INGRESS_ERROR")

    def primary_live_ready(self):
        if not getattr(self,"primary_live_enabled",False):
            return True
        lane = self._primary_live
        return (lane is not None and lane.ready() and self._market_intelligence_lane is not None
                and not self._market_intelligence_lane.snapshot()["fenced"])

    def strategy_live_state(self):
        if not getattr(self,"primary_live_enabled",False):
            return self.state
        lane = self._primary_live
        return lane.read_state() if lane is not None and self.primary_live_ready() else self._empty_primary_state

    def _publish_primary_record(self, record, generation):
        if self._ingress_generation != generation or not self.primary_live_ready():
            return
        self._consumer_hub.publish(record,primary_live=True)
        self._publish_control_spot(record,generation)

    def _start_primary_live(self,generation):
        if not getattr(self,"primary_live_enabled",False):
            return
        from .primary_live_projection import PrimaryLiveProjection
        old = self._primary_live
        if old is not None and not old.stop(timeout=0):
            raise RuntimeError("previous primary live worker still retiring")
        lane = PrimaryLiveProjection(lambda:SharedIndexMarketDataState(publish_shared_cache=False),self._publish_primary_record)
        lane.configure(generation,self.lifecycle.active_descriptor_roster())
        self._primary_live = lane
        lane.start()

    def register_primary_live_consumer(self,name,callback,*,capacity=1024):
        if not getattr(self,"primary_live_enabled",False):
            return self.register_consumer(name,callback,capacity=capacity)
        self._consumer_hub.register(name,callback,capacity=capacity,primary_live=True)

    def offer_market_intelligence_native_iv(self, rows, *, sampled_ns):
        """Forward existing sampler evidence only; non-durable monitor path."""
        lane = getattr(self,"_market_intelligence_lane",None)
        if lane is None or not self.primary_live_ready():
            return False
        enabled,generation = self.strategy_epoch_snapshot()
        return enabled and lane.offer_native_iv(rows,generation,sampled_ns=sampled_ns)

    def market_intelligence_frames(self):
        lane = getattr(self,"_market_intelligence_lane",None)
        return lane.read_frames() if lane is not None and self.primary_live_ready() else ()

    def market_intelligence_health(self):
        lane = getattr(self,"_market_intelligence_lane",None)
        return {"mode":getattr(self,"_market_intelligence_mode","off"),
                "primary_ready":self.primary_live_ready(),
                **(lane.snapshot() if lane is not None else {"enabled":False})}

    def _start_market_intelligence(self, generation):
        if getattr(self,"_market_intelligence_mode","off") == "off":
            return
        from pathlib import Path
        from os import environ
        from .market_intelligence_live import MarketIntelligenceLiveLane,DEFAULT_MAILBOX
        old = self._market_intelligence_lane
        if old is not None and not old.stop(timeout=0):
            old.fence("PREVIOUS_INTELLIGENCE_WORKER_NOT_DRAINED")
            return
        lane = MarketIntelligenceLiveLane(
            mailbox=Path(environ.get("ALGO_MARKET_INTELLIGENCE_MAILBOX",DEFAULT_MAILBOX)),
            reference_directory=Path(environ.get("ALGO_MARKET_INTELLIGENCE_REFERENCE_DIR",
                                                  "/var/lib/algo-trading/market-intelligence")))
        try:
            lane.configure(generation,self.lifecycle.active_descriptor_roster())
            lane.start()
            self._market_intelligence_lane = lane
        except Exception:
            lane.fence("INTELLIGENCE_START_FAILED")
            lane.stop(timeout=0)
            self._market_intelligence_lane = lane

    def register_consumer(self, name: str, callback: Callable[[Any], None], *, capacity: int = 1024) -> None:
        """Register a read-only consumer with an independent bounded delivery lane."""
        self._consumer_hub.register(name, callback, capacity=capacity)

    def register_durable_consumer(
        self, name: str, callback: Callable[[Any], None], journal: Any, *,
        page_size: int = 256,
        record_filter: Callable[[Any], bool] | None = None,
    ) -> None:
        """Register a read-only journal consumer constrained to the live runner universe.

        The runner's active-instrument guard is mandatory. A consumer may add a
        narrower identity/universe predicate (for example, one IV expiry), but
        cannot widen delivery beyond instruments currently owned by this runner.
        Existing register_consumer() queue semantics remain unchanged.
        """
        if record_filter is not None and not callable(record_filter):
            raise ValueError("record_filter must be callable when provided")

        def eligible(record: Any) -> bool:
            if not self.state.is_instrument_allowed(record.instrument):
                return False
            return record_filter is None or bool(record_filter(record))

        self._consumer_hub.register_durable(
            name, callback, journal, page_size=page_size,
            record_filter=eligible,
        )

    def register_durable_projection_consumer(
        self, name: str, callback: Callable[[tuple[Any, ...], Callable[[], bool]], None],
        journal: Any, *, page_size: int = 1024,
        record_filter: Callable[[Any], bool] | None = None,
        projection_guard: Callable[[], None] | None = None,
    ) -> None:
        """Isolate projection retries; never checkpoint uncommitted scanner data."""
        def eligible(record: Any) -> bool:
            return self.state.is_instrument_allowed(record.instrument) and (
                record_filter is None or bool(record_filter(record))
            )
        self._consumer_hub.register_durable(
            name, lambda _record: None, journal, page_size=page_size,
            record_filter=eligible, projection_callback=callback, projection_guard=projection_guard,
            # A sampler acknowledges once per cycle. Scan up to four bounded
            # global pages, but cap per-index materialization at 1,536 records
            # (or one explicitly larger page). Other consumers retain their
            # original delivery/page semantics.
            projection_scan_pages=4, projection_record_limit=max(page_size, 1536),
        )


    def register_sequenced_projection_consumer(
        self, name: str, callback, journal: Any, *, page_size: int = 64,
        record_filter: Callable[[Any], bool] | None = None,
        projection_guard: Callable[[], None] | None = None,
        worker_context=None,
    ) -> None:
        """Opt-in lineage-preserving projection delivery, not a live sampler.

        Distinct consumer name/checkpoint required. Callback owns durable
        idempotence; this embedded hub still advances its cursor separately.
        Do not use filtered delivery as an unfiltered external replay page.
        """
        if not callable(callback) or (record_filter is not None and not callable(record_filter)):
            raise ValueError("sequenced projection requires callable handlers")
        if type(page_size) is not int or not 1 <= page_size <= 256:
            raise ValueError("sequenced projection page size outside 1..256")

        def eligible(record):
            return self.state.is_instrument_allowed(record.instrument) and (
                record_filter is None or bool(record_filter(record))
            )

        self._consumer_hub.register_durable(
            name, lambda _record: None, journal, page_size=page_size,
            record_filter=eligible, projection_callback=callback,
            projection_guard=projection_guard, sequenced_projection=True,
            projection_worker_context=worker_context,
        )

    def unregister_consumer(self, name: str, *, timeout: float = 5.0) -> bool:
        return self._consumer_hub.unregister(name, timeout=timeout)

    def clear_durable_admission_fence(self) -> None:
        """Clear transient durable-admission failure after the recorder recovers."""
        self.state.clear_durable_admission_failed()

    def recover_event_transport_lanes(
        self, *, lanes: Iterable[str], clear_durable_fence: bool = False,
    ) -> dict[str, Any]:
        """Rebuild only degraded event workers, through the existing lifecycle owner.

        Shared durable admission failure remains a global fault unless the
        caller explicitly confirms the durable recorder has recovered. Broker
        ownership, state, hub, and strategy subscriptions are unchanged.
        """
        requested = tuple(dict.fromkeys(lanes))
        if not requested or any(lane not in LANES for lane in requested):
            raise ValueError("invalid event transport recovery lanes")
        with self._callback_condition:
            if not self._running or self._stopping:
                return {"status": "RUNNER_NOT_ACTIVE", "lanes": {}}
            if clear_durable_fence:
                self.state.clear_durable_admission_failed()
            if self.state.durable_admission_failed():
                return {"status": "SHARED_ADMISSION_FAILED", "lanes": {}}
            results = {
                lane: self._event_transport.recover_lane(lane, timeout=0.25)
                for lane in requested
            }
            return {
                "status": "RECOVERED" if all(
                    detail["status"] in ("RECOVERED", "NO_ACTION")
                    for detail in results.values()
                ) else "PENDING",
                "lanes": results,
            }

    def recover_consumer(self, name: str) -> bool:
        """Recover a failed read-only consumer from its retained queue or durable checkpoint."""
        return self._consumer_hub.recover(name)

    def consumer_snapshot(self, name: str | None = None) -> dict[str, Any]:
        """Return isolated consumer diagnostics without exposing mutable worker state."""
        snapshot = self._consumer_hub.snapshot()
        consumers = snapshot.get("consumers", {})
        if name is None:
            return snapshot
        key = str(name).strip()
        return {
            "enabled": snapshot.get("enabled", False),
            "consumer_count": 1 if key in consumers else 0,
            "consumers": {key: consumers[key]} if key in consumers else {},
        }

    def instrument_rows_snapshot(self) -> tuple[dict, ...]:
        """Return a read-only copy of the instrument master already loaded by this runner.

        Consumers such as IV may use contract metadata from this snapshot, but
        must not trigger a second broker/master download or create subscriptions.
        """
        with self._lock:
            return tuple(dict(row) for row in self._rows)

    def _snapshot_recovery_quote(self, descriptor: Any) -> dict[str, Any]:
        """Fetch current FULL quote evidence without injecting it into tick state."""
        client = self._recovery_market_data_client
        if client is None:
            raise RuntimeError("shared Angel REST market-data client is unavailable")
        response = client.quote(
            str(descriptor.exchange).strip().upper(),
            str(descriptor.symbol).strip(),
            str(descriptor.key.token).strip(),
        )
        if not isinstance(response, dict) or response.get("status") is not True:
            raise RuntimeError("Angel One FULL quote response was not successful")
        data = response.get("data")
        fetched = data.get("fetched", []) if isinstance(data, dict) else []
        token = str(descriptor.key.token)
        row = next(
            (item for item in fetched if isinstance(item, dict) and str(item.get("symbolToken")) == token),
            None,
        )
        if row is None:
            raise LookupError(f"Angel One FULL quote did not fetch token {token}")
        return {
            "status": "SNAPSHOT_RECEIVED",
            "source": "ANGEL_ONE_FULL_QUOTE_REST",
            "instrument_key": descriptor.key.value,
            "exchange_feed_time": row.get("exchFeedTime"),
            "exchange_trade_time": row.get("exchTradeTime"),
            "ltp": row.get("ltp"),
            "volume": row.get("tradeVolume"),
            "oi": row.get("opnInterest"),
            "depth_available": isinstance(row.get("depth"), dict),
            "received_at_ns": __import__("time").time_ns(),
            "not_injected_as_tick": True,
        }

    def _on_sequence_observation(
        self, instrument: InstrumentKey, session_id: str | None,
        sequence: int | None, status: str, record: Any, event_id: str,
    ) -> None:
        # This callback runs only after _process_market_data_event confirms live
        # state acceptance. In production, that return also proves the journal
        # admission callback acknowledged the durable event first.
        self._instrument_recovery.observe_live(
            instrument,
            session_id=session_id,
            sequence_status=status,
            record=record,
            event_id=event_id,
            durable_admission_acknowledged=self.state._admit is not None,
        )

    def start(self, instrument_rows: Iterable[dict] | None = None) -> dict:
        # A previous OFF joins the control worker outside the runner lock (the
        # worker may itself be waiting for that lock). Do not let a new ON
        # overtake that join and reuse a still-alive worker thread.
        with self._callback_condition:
            while self._stopping:
                self._callback_condition.wait()
            if self._running:
                return self.snapshot()
            with self._ingress_condition:
                if self._callbacks_inflight or self._ingress_generation is not None:
                    raise RuntimeError("shared index ingress has not reached a quiescent OFF state")
        if not self._control_worker_stopped.wait(timeout=5.0):
            # The worker may have crossed its join deadline just before this
            # check. Reconcile once; never clear the barrier while it is alive.
            if self._control_worker.stop(timeout=0.0):
                self._control_worker_stopped.set()
            if not self._control_worker_stopped.is_set():
                raise RuntimeError("shared index control worker has not stopped after OFF")
        with self._callback_condition:
            while self._stopping:
                self._callback_condition.wait()
            if self._running:
                return self.snapshot()
            with self._ingress_condition:
                if self._callbacks_inflight or self._ingress_generation is not None:
                    raise RuntimeError("shared index ingress has not reached a quiescent OFF state")
            # A timed-out OFF must not clear state or begin a new ON while any
            # previous event worker, queued event, or handler is still active.
            # The transport's own start() guard is too late: state.clear() below
            # would otherwise race a late handler from the previous generation.
            transport_state = self._event_transport.snapshot()
            recovery_state = self._instrument_recovery.snapshot()
            consumer_state = self._consumer_hub.snapshot()
            draining_consumers = any(
                isinstance(item, dict) and item.get("stopping") and item.get("worker_alive")
                for item in consumer_state.get("consumers", {}).values()
            )
            consumer_backlog = any(
                isinstance(item, dict)
                and (int(item.get("queue_depth", 0)) > 0 or int(item.get("in_flight", 0)) > 0)
                for item in consumer_state.get("consumers", {}).values()
            )
            lanes = transport_state.get("lanes", {})
            if (
                transport_state.get("enabled")
                or recovery_state.get("enabled")
                or recovery_state.get("worker_alive")
                or int(recovery_state.get("queue_depth", 0)) != 0
                or draining_consumers
                or consumer_backlog
                or int(transport_state.get("total_worker_count", 0)) != 0
                or any(
                    int(details.get("queue_depth", 0)) != 0
                    or int(details.get("in_flight", 0)) != 0
                    for details in lanes.values()
                    if isinstance(details, dict)
                )
            ):
                raise RuntimeError(
                    "shared index transport, consumer, or recovery workers have not reached a quiescent OFF state"
                )
            lifecycle_state = self.lifecycle.snapshot()
            if any(
                lifecycle_state.get(key) is True
                for key in ("spot_active", "options_active", "futures_active")
            ):
                # A prior OFF may have retained subscriptions because an
                # in-flight recovery worker had not drained. Once the worker
                # and ingress are quiescent, finish that lifecycle teardown
                # before clearing state or starting a new generation.
                self.lifecycle.stop()
            self._run_generation += 1
            generation = self._run_generation
            self._master_refresh_inflight = False
            self._master_refresh_generation = None
            self._start_error = None
            self.rotation.trigger.reset()
            with self._ingress_condition:
                self._spot_records.clear()
                self._startup_ingress = None
            self._futures_expiries.clear()
            self._futures_selection_date = None
            self._futures_selection_cache.clear()
            self.state.clear()
            self.derived_iv.clear()
            self._bootstrap_options_done = False
            self._bootstrap_inflight = False
            self._bootstrap_attempts = 0
            self._bootstrap_last_error = None
            self._bootstrap_started_at = None
            self._bootstrap_completed_at = None
        try:
            rows = tuple(instrument_rows) if instrument_rows is not None else tuple(self.instrument_master.download())
            if not rows:
                raise LookupError("Angel One instrument master is empty")
            option_expiry_selection = self._build_option_expiry_selection(rows)
            with self._lock:
                if generation == self._run_generation:
                    self._option_expiry_selection = option_expiry_selection
            spots = resolve_locked_index_spot_descriptors(self.instrument_master)
            from .common_strategy_feed import CommonStrategyMarketFeed
            futures = []
            future_expiries = {}
            for underlying in LOCKED:
                selected = self.choose_nearest_future(rows, underlying)
                future_expiries[underlying] = selected["expiry"]
                raw_lot = selected["lot_size"]
                lot_size = int(float(raw_lot)) if raw_lot else None
                futures.append(CommonStrategyMarketFeed.descriptor(
                    exchange="NFO", token=selected["token"], symbol=selected["symbol"],
                    instrument_type="future", segment="NFO", expiry=selected["expiry"],
                    lot_size=lot_size, underlying=underlying,
                ))
            # Serialize ON activation against OFF. An older blocked start must not
            # resurrect subscriptions after a later stop advances the run epoch.
            with self._lock:
                if generation != self._run_generation:
                    return self.snapshot()
                self._rows = rows
                self._instrument_recovery.start()
                self._consumer_hub.start()
                self._event_transport.start()
                self._running = True
                self._started_at = datetime.now(IST).isoformat()
                self._master_refresh_started_at = __import__("time").monotonic()
                self._control_worker_stopped.clear()
                self._control_worker.start(generation)
                # Broker callbacks can run synchronously during subscription.
                # Queue them under this epoch, but fence all state/durable
                # admission until the complete initial core roster is installed.
                with self._ingress_condition:
                    self._startup_ingress = _StartupIngressGate(generation)
                self.lifecycle.start_spot(spots)
                self.lifecycle.start_futures(tuple(futures))
                # Publish the initial core subscription universe immediately.
                # Durable readers must be allowed to consume spot/futures ticks
                # before the first spot pair triggers option bootstrap.
                self._sync_state_universe()
                self._start_primary_live(generation)
                self._start_market_intelligence(generation)
                self._futures_expiries = future_expiries
                local_now = datetime.now(IST)
                self._futures_selection_date = local_now.date()
                self._futures_selection_after_close = local_now.time() >= datetime_time(15, 30)
                self._futures_selection_cache = {
                    underlying: self.choose_nearest_future(rows, underlying, today=self._futures_selection_date)
                    for underlying in LOCKED
                }
                # Commit only after the roster/dictionary is installed. Wake
                # queued workers in existing FIFO order, preserving first ticks.
                with self._ingress_condition:
                    self._ingress_generation = generation
                    gate = self._startup_ingress
                    gate.committed = True
                    gate.decided.set()
                    self._startup_ingress = None
            return self.snapshot()
        except Exception as exc:
            with self._callback_condition:
                if generation != self._run_generation:
                    return self.snapshot()
                self._stopping = True
                self._running = False
                with self._ingress_condition:
                    self._ingress_generation = None
                    gate = self._startup_ingress
                    if gate is not None and gate.generation == generation:
                        gate.decided.set()  # rejected startup, never persist its queued frames
                    self._spot_records.clear()
                self._bootstrap_options_done = False
                self._bootstrap_inflight = False
                self._futures_expiries.clear()
                self._futures_selection_date = None
                self._futures_selection_after_close = None
                self._futures_selection_cache.clear()
                self._started_at = None
                self._start_error = f"{type(exc).__name__}: {exc}"[:240]
            try:
                with self._ingress_condition:
                    drained = self._ingress_condition.wait_for(
                        lambda: self._callbacks_inflight == 0,
                        timeout=self._ingress_drain_timeout_seconds,
                    )
                if drained:
                    self._cleanup_failed_start()
                else:
                    with self._lock:
                        self._start_error = ("startup ingress drain timed out; state retained fail-closed; "
                                             + str(self._start_error))[:240]
            finally:
                with self._callback_condition:
                    self._stopping = False
                    self._callback_condition.notify_all()
            return self.snapshot()

    def _cleanup_failed_start(self) -> None:
        """Fence startup failures without clearing data under in-flight workers."""
        lane = getattr(self,"_market_intelligence_lane",None)
        if lane is not None:
            lane.stop(timeout=0)
        primary = getattr(self,"_primary_live",None)
        if primary is not None:
            primary.stop(timeout=0)
        failures = []
        outcomes = {}
        for name, worker in (
            ("event transport", self._event_transport),
            ("instrument recovery", self._instrument_recovery),
            ("consumer hub", self._consumer_hub),
        ):
            try:
                outcomes[name] = bool(worker.stop(timeout=2.0, drain=False))
                if not outcomes[name]:
                    failures.append(name)
            except Exception:
                outcomes[name] = False
                failures.append(name)
        if outcomes["instrument recovery"]:
            try:
                self.lifecycle.stop()
            except Exception:
                failures.append("lifecycle")
        try:
            if self._control_worker.stop():
                self._control_worker_stopped.set()
            else:
                failures.append("control worker")
        except Exception:
            failures.append("control worker")
        with self._lock:
            if not failures:
                self.state.clear()
                self.derived_iv.clear()
            else:
                detail = ", ".join(failures)
                self._start_error = f"startup cleanup incomplete ({detail}); state retained fail-closed; {self._start_error}"[:240]

    def stop(self) -> dict:
        # Fence new callback admission first, then drain accepted event partitions
        # before clearing state. This preserves OFF's no-late-publication barrier.
        with self._callback_condition:
            while self._stopping:
                self._callback_condition.wait()
            self._stopping = True
            with self._ingress_condition:
                self._ingress_generation = None
                # OFF may win the lifecycle lock after subscribe throws but
                # before the failed-start exception handler acquires it.
                # Always release an undecided startup gate before draining.
                gate = self._startup_ingress
                if gate is not None:
                    gate.decided.set()
                self._spot_records.clear()
            lane = getattr(self,"_market_intelligence_lane",None)
            if lane is not None:
                lane.fence("OWNER_STOPPED")
            primary = getattr(self,"_primary_live",None)
            if primary is not None:
                primary.fence("OWNER_STOPPED")
            self._run_generation += 1
            self._running = False
            self._bootstrap_options_done = False
            self._bootstrap_inflight = False
            self.rotation.trigger.reset()
        with self._ingress_condition:
            ingress_drained = self._ingress_condition.wait_for(
                lambda: self._callbacks_inflight == 0,
                timeout=self._ingress_drain_timeout_seconds,
            )
        if not ingress_drained:
            # Do not clear state, stop the transport under a still-admitted
            # callback, or allow a replacement ON. A later OFF can retry after
            # the actual callback returns; ingress remains fenced.
            with self._callback_condition:
                self._start_error = "Shared index ingress drain timed out; ownership retained"
                self._stopping = False
                self._callback_condition.notify_all()
            raise TimeoutError("shared index ingress callbacks did not drain; ownership retained")

        if lane is not None:
            lane.stop(timeout=0)
        if primary is not None:
            primary.stop(timeout=0)
        transport_drained = self._event_transport.stop(timeout=5.0, drain=True)
        # Stop the recovery control-plane even when ingress misses its
        # drain deadline. _running is already fenced, so late transport
        # callbacks can only be rejected; they cannot enqueue new recovery work.
        recovery_drained = self._instrument_recovery.stop(
            timeout=5.0, drain=transport_drained
        )
        consumers_drained = (
            self._consumer_hub.stop(timeout=5.0, drain=True)
            if transport_drained and recovery_drained else False
        )
        lifecycle_error = None
        try:
            # The recovery worker must be drained before stopping subscriptions;
            # once it is stopped, lifecycle teardown is safe even if an ingress
            # worker missed its deadline. Retain state until every worker drains.
            if recovery_drained:
                try:
                    self.lifecycle.stop()
                except Exception as exc:
                    lifecycle_error = exc
            else:
                lifecycle_error = TimeoutError(
                    "shared index instrument recovery worker did not drain; subscriptions retained fail-closed"
                )

            all_drained = transport_drained and recovery_drained and consumers_drained
            if all_drained and lifecycle_error is None:
                with self._callback_condition:
                    self.state.clear()
                    self.derived_iv.clear()
            elif lifecycle_error is None:
                if not transport_drained:
                    detail = "shared index event transport did not drain"
                else:
                    detail = "shared index consumer workers did not drain"
                lifecycle_error = TimeoutError(f"{detail}; state retained fail-closed")
            with self._lock:
                self._started_at = None
        finally:
            # Join the control worker outside the runner lock. A timeout leaves
            # the event transport non-restartable until its worker has exited.
            try:
                if self._control_worker.stop():
                    self._control_worker_stopped.set()
            finally:
                with self._callback_condition:
                    self._stopping = False
                    self._callback_condition.notify_all()
        if lifecycle_error is not None:
            raise lifecycle_error
        return self.snapshot()

    def flush_rotations(self) -> tuple[str, ...]:
        # Serialize external pending flushes with live spot callbacks. Successful
        # rotations must immediately retire old keys from state/cache so late
        # frames cannot resurrect stale quotes between callback-driven syncs.
        with self._lock:
            if not self._running:
                return ()
            completed = self.rotation.flush_due()
            if completed:
                self._sync_state_universe()
            return completed

    def latest(self, instrument_key: str):
        return self.state.latest(instrument_key)

    def capture_process_export(self) -> dict | None:
        """Nonblocking bounded snapshot for an external read-only process.

        Capture one roster and its accepted latest record references under
        the existing lifecycle->state lock order. No history, derived IV,
        consumer callbacks, or disk serialization runs under these locks.
        """
        if not self._lock.acquire(blocking=False):
            return None
        try:
            enabled = self._running and not self._stopping
            generation = self._run_generation
            bootstrap = enabled and self._bootstrap_options_done
            if enabled:
                lifecycle = self.lifecycle
                if not lifecycle._lock.acquire(blocking=False):
                    return None
                try:
                    manager = lifecycle._spot_feed.manager
                    descriptors = manager.registry.try_get_many(lifecycle.active_keys())
                    if descriptors is None:
                        return None
                    captured = self.state.try_export_latest(tuple(
                        descriptor.key.value for descriptor in descriptors
                    ))
                    if captured is None:
                        return None
                    records, admission_failed = captured
                finally:
                    lifecycle._lock.release()
            else:
                descriptors, records, admission_failed = (), (), False
            lanes = self._event_transport.try_export_lane_statuses()
            if lanes is None:
                return None
            return {
                "enabled": enabled,
                "initial_option_bootstrap_done": bootstrap,
                "run_generation": generation,
                "durable_admission_failed": admission_failed,
                "descriptors": descriptors,
                "records": records,
                "lanes": lanes,
            }
        finally:
            self._lock.release()

    def strategy_option_roster_snapshot(self) -> dict:
        """Read the authoritative option roster without core quote/state work.

        Projection guards and IV attachment checks need only these identities.
        Preserve runner -> lifecycle lock ordering and the exact run generation;
        never substitute cached descriptors across a roster change.
        """
        with self._lock:
            enabled = self._running
            bootstrap_done = self._bootstrap_options_done
            generation = self._run_generation
            options = ()
            if enabled and bootstrap_done:
                lifecycle = self.lifecycle
                with lifecycle._lock:
                    registry = lifecycle._spot_feed.manager.registry
                    options = tuple(
                        descriptor for key in lifecycle._option_keys
                        if (descriptor := registry.get(key)) is not None
                    )
            return {
                "enabled": enabled,
                "initial_option_bootstrap_done": bootstrap_done,
                "run_generation": generation,
                "option_descriptors": options,
            }

    def strategy_universe_snapshot(self) -> dict:
        """Return one lock-consistent, read-only view for local strategy consumers.

        Runner mutations acquire _lock before lifecycle mutations. Keep that
        ordering here so active roles, option contracts, spot prices and epoch
        cannot be assembled from different rotation states. This deliberately
        avoids the analytics-heavy public snapshot path.
        """
        with self._lock:
            enabled = self._running
            bootstrap_done = self._bootstrap_options_done
            generation = self._run_generation
            if not enabled or not bootstrap_done:
                return {
                    "enabled": enabled,
                    "initial_option_bootstrap_done": bootstrap_done,
                    "run_generation": generation,
                    "active_descriptors": {},
                    "option_descriptors": (),
                    "latest_spots": {},
                }
            lifecycle = self.lifecycle
            with lifecycle._lock:
                manager = lifecycle._spot_feed.manager
                keys = lifecycle.active_keys()
                active = {
                    key.value: descriptor
                    for key in keys
                    if (descriptor := manager.registry.get(key)) is not None
                }
                options = tuple(
                    descriptor for key in lifecycle._option_keys
                    if (descriptor := manager.registry.get(key)) is not None
                )
            now_ns = __import__("time").time_ns()
            max_age_ns = self.state.max_age_ns
            spots = {}
            for underlying, record in self._spot_records_snapshot().items():
                age_ns = now_ns - int(record.timestamp_ns)
                spots[underlying] = {
                    "price": record.ltp,
                    "timestamp_ns": record.timestamp_ns,
                    "age_ns": max(0, age_ns),
                    "fresh": -1_000_000_000 <= age_ns <= max_age_ns,
                    "max_age_ns": max_age_ns,
                }
            return {
                "enabled": True,
                "initial_option_bootstrap_done": True,
                "run_generation": generation,
                "active_descriptors": active,
                "option_descriptors": options,
                "latest_spots": spots,
            }

    def strategy_tape_snapshot(self):
        """Read existing active spot/futures tapes without touching subscriptions."""
        if not self._lock.acquire(blocking=False):
            return None
        try:
            enabled, generation = self._running, self._run_generation
        finally:
            self._lock.release()
        owner_enabled = enabled
        if enabled and not self.primary_live_ready():
            enabled = False
        captured = self.strategy_live_state().strategy_tape_snapshot(include_arrivals=True) if enabled else ({}, {})
        if captured is None or not self._lock.acquire(blocking=False):
            return None
        try:
            if generation != self._run_generation or owner_enabled != self._running:
                return None
        finally:
            self._lock.release()
        tapes, arrivals = captured
        return {"enabled": enabled, "generation": generation, "tapes": tapes, "arrivals": arrivals}

    def strategy_epoch_snapshot(self) -> tuple[bool, int]:
        """Cheap generation fence; do not traverse registry or analytics on tick delivery."""
        with self._lock:
            return self._running and not self._stopping, self._run_generation

    @contextmanager
    def strategy_epoch_guard(self, expected_generation: int):
        """Serialize only final local signal admission with owner lifecycle changes.

        Consumers must perform feature evaluation OUTSIDE this guard. It is not
        a broker subscription or a replacement for their independent hub lane.
        """
        with self._lock:
            yield self._running and not self._stopping and self._run_generation == expected_generation

    def readiness_snapshot(self) -> dict:
        """Return lock-only readiness flags for hot-path consumers.

        This deliberately avoids state/lifecycle/registry traversal. It is not a
        substitute for the detailed health snapshot exposed to diagnostics.
        """
        with self._lock:
            bootstrap_done = self._bootstrap_options_done
            enabled = self._running
        # Keep this hot-path contract intentionally minimal and backwards-compatible.
        # Detailed per-index diagnostics belong to health_snapshot(), not readiness polling.
        return {
            "enabled": enabled,
            "initial_option_bootstrap_done": bootstrap_done,
        }

    def dashboard_spot_snapshot(self) -> dict:
        """Only the two source spot records; never decorate option IV."""
        with self._lock:
            running = self._running
            records = tuple(self._spot_records_snapshot().values())
        now_ns = __import__("time").time_ns()
        return {
            "enabled": running,
            "records": [
                dict(
                    record.as_dict(),
                    feed_age_seconds=(
                        0.0 if -1_000_000_000 <= (now_ns - record.timestamp_ns) < 0
                        else (now_ns - record.timestamp_ns) / 1e9
                    ),
                )
                for record in records
            ],
        }

    def token_coverage_snapshot(self) -> dict:
        """Read-only desired-vs-observed token evidence from lifecycle and cache.

        This reports local desired ownership and observed records, not an Angel
        One subscription acknowledgement. Never invokes broker or transport.
        """
        from .shared_index_token_observation import (reconcile_observed_token_identities, fence_token_coverage_snapshot)

        identity_snapshot = getattr(self.lifecycle, "subscription_identity_snapshot", None)
        if not callable(identity_snapshot):
            return {
                "status": "IDENTITY_SNAPSHOT_UNAVAILABLE",
                "snapshot_consistent": False,
                "groups": {},
                "broker_acknowledgement_verified": False,
            }

        with self._lock:
            generation = self._run_generation
            lifecycle_tokens = identity_snapshot()
        groups = lifecycle_tokens["groups"]
        observed = []
        for name, group in groups.items():
            venue = "NSE" if name == "spot" else "NFO"
            tokens = [item["token"] for item in group["keys"]]
            observed.extend(self.state.latest_records_for_tokens(
                tokens, exchange=venue, segment=venue,
            ))
        result = reconcile_observed_token_identities(lifecycle_tokens, observed)
        with self._lock:
            consistent = generation == self._run_generation
            current_tokens = identity_snapshot()
        return fence_token_coverage_snapshot(
            result, generation_unchanged=consistent,
            initial_roster=lifecycle_tokens, current_roster=current_tokens,
        )

    def health_snapshot(self, *, lightweight_transport: bool = False) -> dict:
        """Return lightweight runner health without decorating/calculating IV records."""
        with self._lock:
            running = self._running
            generation = self._run_generation
            started_at = self._started_at
            error = self._start_error
            bootstrap_done = self._bootstrap_options_done
            bootstrap_inflight = getattr(self, "_bootstrap_inflight", False)
            bootstrap_attempts = getattr(self, "_bootstrap_attempts", 0)
            bootstrap_error = getattr(self, "_bootstrap_last_error", None)
            bootstrap_started_at = getattr(self, "_bootstrap_started_at", None)
            bootstrap_completed_at = getattr(self, "_bootstrap_completed_at", None)
            master_refresh_error = self._master_refresh_error
            master_last_refresh_at = self._master_last_refresh_at
            expiry_selection = {
                key: dict(value)
                for key, value in getattr(self, "_option_expiry_selection", {}).items()
            }
        state = self.state.snapshot()
        lifecycle = self.lifecycle.snapshot(lightweight_transport=True) if lightweight_transport else self.lifecycle.snapshot()
        now_ns = __import__("time").time_ns()
        spot_records = self._spot_records_snapshot()
        latest_spots = {
            symbol: {
                "price": record.ltp,
                "timestamp_ns": record.timestamp_ns,
                "age_seconds": max(0.0, (now_ns - record.timestamp_ns) / 1e9),
            }
            for symbol, record in spot_records.items()
        }
        spot_freshness = self._spot_freshness_snapshot(spot_records, now_ns)
        option_bootstrap_by_underlying = self._option_bootstrap_status_snapshot(
            bootstrap_done, spot_freshness, inflight=bootstrap_inflight,
            last_error=bootstrap_error, attempts=bootstrap_attempts,
        )
        feed_groups = state.get("feed_health_by_group", {})
        expected = EXPECTED_FEED_GROUPS
        counts = {}
        for underlying, required in expected.items():
            counts[underlying] = {}
            for kind in ("index", "future", "option"):
                group = feed_groups.get(underlying + ":" + kind, {})
                counts[underlying][kind] = int(group.get("count", 0))
        lifecycle_fields_present = any(
            key in lifecycle for key in (
                "spot_active", "spot_instruments", "futures_active",
                "futures_instruments", "options_active", "options_instruments",
            )
        )
        # Subscription ownership is authoritative for readiness. The observed
        # state is tick-driven: illiquid option contracts may not emit within
        # the freshness window, even though all 48 contracts remain subscribed.
        # Lifecycle start/rotation validates the exact locked CE/PE composition.
        universe_complete = (
            _lifecycle_universe_complete(lifecycle)
            if lifecycle_fields_present
            else _observed_universe_complete(feed_groups)
        )
        all_records_fresh = int(state.get("instrument_count", 0)) == EXPECTED_LOCKED_INSTRUMENT_COUNT and int(state.get("fresh_count", 0)) == EXPECTED_LOCKED_INSTRUMENT_COUNT
        readiness = _readiness_from_groups(
            running=running, bootstrap_done=bootstrap_done,
            universe_complete=universe_complete, feed_groups=feed_groups,
        )
        live_data_ready = readiness["live_data_ready"]
        control_worker = getattr(self, "_control_worker", None)
        control_worker_snapshot = (
            control_worker.snapshot() if control_worker is not None
            else {"status": "UNAVAILABLE", "mailbox_capacity": 2, "pending_records": 0}
        )
        event_transport_snapshot = (
            self._event_transport.snapshot()
            if getattr(self, "_event_transport", None) is not None
            else {"enabled": False, "status": "UNAVAILABLE", "lanes": {}}
        )
        consumer_hub_snapshot = (
            self._consumer_hub.snapshot()
            if getattr(self, "_consumer_hub", None) is not None
            else {"enabled": False, "consumer_count": 0, "consumers": {}}
        )
        pipeline_observability = _pipeline_observability_snapshot(
            state, event_transport_snapshot, consumer_hub_snapshot,
            journal=state.get("observation_journal"),
        )
        from .shared_index_aggregate_coverage import assess_feed_coverage
        coverage_diagnostics = assess_feed_coverage(lifecycle, feed_groups)
        try:
            token_coverage = self.token_coverage_snapshot()
        except Exception:
            # Optional diagnostics must not take down the core live-health API.
            # Never infer missing subscriptions from an unavailable sample.
            token_coverage = {
                "status": "DIAGNOSTIC_UNAVAILABLE",
                "snapshot_consistent": False,
                "groups": {},
                "broker_acknowledgement_verified": False,
            }
        result = {
            "runner": "shared-index-market-data",
            "checked_at": __import__("datetime").datetime.fromtimestamp(now_ns / 1e9, tz=IST).isoformat(),
            "enabled": running,
            "started_at": started_at,
            "last_error": error,
            "initial_option_bootstrap_done": bootstrap_done,
            "option_expiry_selection": expiry_selection,
            "spot_freshness": spot_freshness,
            "option_bootstrap_by_underlying": option_bootstrap_by_underlying,
            "option_bootstrap": {
                "status": "SUBSCRIBED" if bootstrap_done else "RUNNING" if bootstrap_inflight else "FAILED" if bootstrap_error else "WAITING",
                "attempts": bootstrap_attempts,
                "last_error": bootstrap_error,
                "started_at": bootstrap_started_at,
                "completed_at": bootstrap_completed_at,
            },
            "state": state,
            "lifecycle": lifecycle,
            "latest_spots": latest_spots,
            "feed_health_by_group": feed_groups,
            "coverage_diagnostics": coverage_diagnostics,
            "token_coverage": token_coverage,
            "universe_coverage": {"counts": counts, "complete": _observed_universe_complete(feed_groups)},
            "all_records_fresh": all_records_fresh,
            "live_data_ready": live_data_ready,
            "core_market_data_ready": readiness["core_market_data_ready"],
            "option_quote_coverage": readiness["option_quote_coverage"],
            "readiness_reason": readiness["readiness_reason"],
            "readiness": readiness,
            "control_worker": control_worker_snapshot,
            "event_transport": event_transport_snapshot,
            "consumer_hub": consumer_hub_snapshot,
            "market_intelligence": self.market_intelligence_health(),
            "primary_live": self._primary_live.snapshot() if getattr(self,"_primary_live",None) is not None else {"ready":False,"enabled":False},
            "pipeline_observability": pipeline_observability,
            "instrument_recovery": (
                self._instrument_recovery.snapshot()
                if getattr(self, "_instrument_recovery", None) is not None
                else {"enabled": False, "status": "UNAVAILABLE"}
            ),
            "master_refresh": {
                "last_success_at": master_last_refresh_at,
                "last_error": master_refresh_error,
            },
        }
        with self._lock:
            generation_current = self._run_generation == generation and self._running == running
        return _fence_reported_readiness(result, generation_current=generation_current)


    def snapshot(self) -> dict:
        with self._lock:
            running = self._running
            generation = self._run_generation
            started_at = self._started_at
            error = self._start_error
            bootstrap_done = self._bootstrap_options_done
        state = self.state.snapshot()
        lifecycle = self.lifecycle.snapshot()
        rotation = self.rotation.snapshot()
        now_ns = __import__("time").time_ns()
        with self._lock:
            spot_records = self._spot_records_snapshot()
            expiry_selection = {key: dict(value) for key, value in self._option_expiry_selection.items()}
        latest_spots = {
            symbol: {
                "price": record.ltp,
                "timestamp_ns": record.timestamp_ns,
                "age_seconds": max(0.0, (now_ns - record.timestamp_ns) / 1e9),
            }
            for symbol, record in spot_records.items()
        }
        spot_freshness = self._spot_freshness_snapshot(spot_records, now_ns)
        option_bootstrap_by_underlying = self._option_bootstrap_status_snapshot(bootstrap_done, spot_freshness)
        # Last-known valid spot remains usable for calculations; age is exposed
        # separately by spot_freshness and never suppresses derived analytics.
        spot_prices = {symbol: record.ltp for symbol, record in spot_records.items()
                       if record.ltp is not None and 0 <= now_ns - record.timestamp_ns}
        control_worker = getattr(self, "_control_worker", None)
        control_worker_snapshot = (
            control_worker.snapshot() if control_worker is not None
            else {"status": "UNAVAILABLE", "mailbox_capacity": 2, "pending_records": 0}
        )
        enriched_records = self.derived_iv.decorate(self.state.records_snapshot(), spot_prices)
        aggregates = {}
        for underlying in LOCKED:
            side = {"CE": {}, "PE": {}}
            aggregate_fields = ("oi", "volume", "oi_delta_1s", "oi_delta_3s", "oi_delta_5s", "volume_delta_1s", "volume_delta_3s", "volume_delta_5s")
            valid_counts = {"CE": {}, "PE": {}}
            for record in enriched_records:
                if record.get("underlying") != underlying or record.get("instrument_type") != "option":
                    continue
                option_side = record.get("option_type")
                if option_side not in side:
                    continue
                bucket = side[option_side]
                for field in aggregate_fields:
                    value = record.get(field)
                    if value is None:
                        continue
                    bucket[field] = bucket.get(field, 0) + value
                    valid_counts[option_side][field] = valid_counts[option_side].get(field, 0) + 1
            # Missing short-window deltas stay None instead of being disguised as zero.
            for option_side, bucket in side.items():
                for field in aggregate_fields:
                    if valid_counts[option_side].get(field, 0) == 0:
                        bucket[field] = None
            calls, puts = side["CE"], side["PE"]
            call_oi, put_oi = calls.get("oi", 0), puts.get("oi", 0)
            call_volume, put_volume = calls.get("volume", 0), puts.get("volume", 0)
            aggregates[underlying] = {
                "call": calls, "put": puts,
                "oi_put_call_ratio": (put_oi / call_oi) if call_oi is not None and put_oi is not None and call_oi > 0 else None,
                "oi_side_imbalance": ((put_oi - call_oi) / (put_oi + call_oi)) if put_oi is not None and call_oi is not None and put_oi + call_oi > 0 else None,
                "volume_side_imbalance": ((put_volume - call_volume) / (put_volume + call_volume)) if put_volume is not None and call_volume is not None and put_volume + call_volume > 0 else None,
            }
        for row in enriched_records:
            underlying = str(row.get("underlying") or "").upper()
            spot = spot_prices.get(underlying)
            strike = row.get("strike")
            if row.get("instrument_type") == "option" and spot is not None and strike is not None:
                row["distance_from_spot"] = float(strike) - float(spot)
                row["distance_from_spot_pct"] = (float(strike) - float(spot)) / float(spot) * 100.0 if float(spot) > 0 else None
                row["moneyness"] = "ATM" if abs(float(strike) - float(spot)) <= max(float(row.get("tick_size") or 0), 1.0) else ("ITM" if (row.get("option_type") == "CE" and float(strike) < float(spot)) or (row.get("option_type") == "PE" and float(strike) > float(spot)) else "OTM")
            else:
                row["distance_from_spot"] = None
                row["distance_from_spot_pct"] = None
                row["moneyness"] = None
        # Readiness is structural, not just a total-count check: all locked
        # underlyings must have their spot + future and complete CE/PE grids.
        type_counts = {"index": 0, "future": 0, "option": 0}
        per_underlying = {
            underlying: {"index": 0, "future": 0, "option": 0, "CE": 0, "PE": 0}
            for underlying in LOCKED
        }
        for record in enriched_records:
            kind = str(record.get("instrument_type") or "").strip().lower()
            underlying = str(record.get("underlying") or "").strip().upper()
            if kind in type_counts:
                type_counts[kind] += 1
            if underlying not in per_underlying or kind not in per_underlying[underlying]:
                continue
            per_underlying[underlying][kind] += 1
            if kind == "option":
                side = str(record.get("option_type") or "").strip().upper()
                if side in {"CE", "PE"}:
                    per_underlying[underlying][side] += 1
        expected_by_underlying = {
            name: {
                "index": 1, "future": 1, "option": contracts,
                "CE": LOCKED_OPTION_STRIKE_COUNTS[name],
                "PE": LOCKED_OPTION_STRIKE_COUNTS[name],
            }
            for name, contracts in LOCKED_OPTION_CONTRACT_COUNTS.items()
        }
        observed_universe_complete = type_counts == {
            "index": 2, "future": 2,
            "option": sum(item["option"] for item in EXPECTED_FEED_GROUPS.values()),
        }
        observed_universe_complete = observed_universe_complete and all(
            per_underlying[underlying] == expected_by_underlying[underlying]
            for underlying in LOCKED
        )
        universe_complete = observed_universe_complete and _lifecycle_universe_complete(lifecycle)
        feed_groups = state.get("feed_health_by_group", {})
        all_records_fresh = len(enriched_records) == EXPECTED_LOCKED_INSTRUMENT_COUNT and all(
            record.get("fresh") for record in enriched_records
        )
        readiness = _readiness_from_groups(
            running=running, bootstrap_done=bootstrap_done,
            universe_complete=universe_complete, feed_groups=feed_groups,
        )
        live_data_ready = readiness["live_data_ready"]
        master_refresh = {
            "inflight": self._master_refresh_inflight,
            "last_success_at": self._master_last_refresh_at,
            "last_error": self._master_refresh_error,
            "interval_seconds": self._master_refresh_interval_seconds,
        }
        result = {
            "runner": "shared-index-market-data",
            "enabled": running,
            "started_at": started_at,
            "last_error": error,
            "initial_option_bootstrap_done": bootstrap_done,
            "spot_universe": list(LOCKED),
            "latest_spots": latest_spots,
            "futures_expiries": dict(self._futures_expiries),
            "option_expiry_selection": expiry_selection,
            "spot_freshness": spot_freshness,
            "option_bootstrap_by_underlying": option_bootstrap_by_underlying,
            "future_selection": "nearest listed non-expired NFO FUTIDX per underlying",
            "option_universe": {"NIFTY": "weekly ATM +/- 6", "BANKNIFTY": "monthly ATM +/- 5"},
            "state": state,
            "records": enriched_records,
            "universe_coverage": {
                "counts": type_counts, "per_underlying": per_underlying,
                "complete": universe_complete, "observed_records_complete": observed_universe_complete,
            },
            "all_records_fresh": all_records_fresh,
            "core_market_data_ready": readiness["core_market_data_ready"],
            "option_quote_coverage": readiness["option_quote_coverage"],
            "readiness_reason": readiness["readiness_reason"],
            "readiness": readiness,
            "control_worker": control_worker_snapshot,
            "event_transport": (
                self._event_transport.snapshot()
                if getattr(self, "_event_transport", None) is not None
                else {"enabled": False, "status": "UNAVAILABLE"}
            ),
            "consumer_hub": (
                self._consumer_hub.snapshot()
                if getattr(self, "_consumer_hub", None) is not None
                else {"enabled": False, "consumer_count": 0, "consumers": {}}
            ),
            "instrument_recovery": (
                self._instrument_recovery.snapshot()
                if getattr(self, "_instrument_recovery", None) is not None
                else {"enabled": False, "status": "UNAVAILABLE"}
            ),
            "master_refresh": master_refresh,
            "option_flow_aggregates": aggregates,
            "derived_iv_model": {"status": "DISABLED", "reason": "LOCAL_IV_CALCULATION_DISABLED", "iv_fields": "NULL", "volume_source": "broker_day_volume", "oi_source": "broker_open_interest"},
            "lifecycle": lifecycle,
            "rotation": rotation,
            "live_data_ready": live_data_ready,
        }
        with self._lock:
            generation_current = self._run_generation == generation and self._running == running
        return _fence_reported_readiness(result, generation_current=generation_current)



__all__ = ["SharedIndexMarketDataRunner", "choose_locked_expiry"]


