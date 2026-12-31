"""Bounded lane-isolated, per-instrument ordered transport for Shared Runner events.

The transport sits after canonical normalization and before SharedIndexMarketDataState.
It owns no broker sockets or subscriptions. Each market-data lane has independent
worker pools; key-aware scheduling preserves one in-flight observation per instrument.
"""
from __future__ import annotations

from collections import OrderedDict, deque
from collections.abc import Mapping
from dataclasses import dataclass, fields, replace
from enum import Enum
from functools import lru_cache
from hashlib import blake2b
from math import ceil, isfinite
from operator import attrgetter
from queue import Empty, Full, Queue
from threading import Condition, Event, Lock, Thread
from time import monotonic, monotonic_ns, time_ns
from types import MappingProxyType
from typing import Any, Callable

from .contracts import InstrumentKey, MarketDataRecord
from .shared_index_admission_continuation import (
    AdmissionTicket, AdmissionWakeup, DeferredAdmission, DeferredBatchAdmission,
    MAX_FUTURES_MICROBATCH_SIZE, MAX_OTHER_MICROBATCH_SIZE, MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE,
    CORE_ADMISSION_ENQUEUED_NS, MICROBATCH_DISPATCH, OPTIONS_BACKLOG, OPTIONS_CATCHUP_BATCH,
)
from .provider_sequence_tracker import ProviderSequenceTracker


LANES = ("spot", "options", "futures")
# Options carry the vast majority of events and many independent keys.
# Static worker count for the whole owner lifetime, never a dynamic thread
# spawner. All partition queues still share the same lane capacity.
PRODUCTION_PARTITION_COUNTS = MappingProxyType({"spot": 4, "options": 12, "futures": 4})
# A synchronous worker remains occupied until its durable ACK. Give that
# path a full 32-key options cohort without increasing lane queue capacity.
# Continuations already release workers while awaiting ACK; retain 4/12/4.
PRODUCTION_SYNC_PARTITION_COUNTS = MappingProxyType({"spot": 4, "options": 32, "futures": 4})


def production_partition_counts(*, continuation_admission: bool):
    return PRODUCTION_PARTITION_COUNTS if continuation_admission else PRODUCTION_SYNC_PARTITION_COUNTS


# Fixed bounded outstanding keys in continuation mode; worker counts stay 4/12/4.
PRODUCTION_CONTINUATION_LIMITS = MappingProxyType({"spot": 4, "options": 64, "futures": 4})
# No collection delay: take only the already queued FIFO prefix, per key.
# A slow receipt can leave >8 ticks queued on either futures key; the
# next claim drains a larger prefix rather than requiring another round trip.
# Options likewise drain a queued prefix of up to eight, not a timed batch.
PRODUCTION_MICROBATCH_LIMITS = MappingProxyType({
    "spot": 8, "options": 8, "futures": MAX_FUTURES_MICROBATCH_SIZE,
})
# Retain the ordinary 2048 pending-record budget for all lanes and custom
# transports. A production continuation/microbatch options lane has a bounded
# additional 4096-record burst reserve (about 3.6s total at 1700 options/s).
# The prior 4096 total slots overflowed during a measured 2.55s disk stall.
# This bounds loss protection, not the time a record may meet its latency SLO.
# This is memory headroom, not an ACK, latency gate or durable acceptance.
PRODUCTION_PENDING_CAPACITY = 2048
PRODUCTION_OPTIONS_RESERVE = 4096
# The previous 512-event trigger was missed by a measured 508-event options
# backlog spread across many keys. Start bounded aged-prefix catch-up at
# 256 queued options so per-key FIFO work can amortize recorder IPC earlier.
PRODUCTION_OPTIONS_CATCHUP_DEPTH = 256
OPTION_BACKLOG_AGE_NS = 8_000_000
# Give ACK reconciliation a head start without starving eligible new claims.
# Measured in work items (each bounded by its lane's normal or catch-up limit).
_COMPLETION_BURST = 4
LANE_RECOVERY_STATUSES = frozenset({
    "DEGRADED_OVERFLOW", "DEGRADED_HANDLER", "DEGRADED_WORKER_EXIT",
    "DEGRADED_HANDLER_STALL", "DEGRADED_RECOVERING",
})
_INSTRUMENT_LANE = {"index": "spot", "option": "options", "future": "futures"}

# Match dataclass equality exactly, ignoring only the two local ingress clocks.
# Do not reconstruct/validate a whole canonical record for each duplicate.
_SOURCE_CONTENT = attrgetter(*(field.name for field in fields(MarketDataRecord)
                               if field.compare and field.name not in {
                                   "received_at_monotonic_ns", "received_at_wall_ns",
                               }))


def _same_source_content(record: MarketDataRecord, previous: MarketDataRecord) -> bool:
    if type(record) is MarketDataRecord and type(previous) is MarketDataRecord:
        return _SOURCE_CONTENT(record) == _SOURCE_CONTENT(previous)
    # Preserve subclass-specific dataclass equality/validation semantics.
    return replace(record, received_at_monotonic_ns=previous.received_at_monotonic_ns,
                   received_at_wall_ns=previous.received_at_wall_ns) == previous


class TransportAdmission(Enum):
    ACCEPTED = "ACCEPTED"
    EXACT_DUPLICATE_REJECTED = "EXACT_DUPLICATE_REJECTED"
    LANE_FENCED = "LANE_FENCED"
    REJECTED = "REJECTED"


@dataclass(frozen=True)
class MarketDataEvent:
    lane: str
    partition: int
    instrument_key: str
    event_id: str
    provider_session_id: str | None
    provider_sequence_number: int | None
    feed_epoch: str
    record: Any
    enqueued_at_ns: int
    owner_generation: int
    sequence_status: str = "GAP_UNVERIFIABLE"
    sequence_previous: int | None = None
    sequence_current: int | None = None
    epoch_status: str = "UNVERIFIABLE"
    schema_version: int = 1

    def __post_init__(self) -> None:
        if self.schema_version != 1:
            raise ValueError("unsupported market-data event schema version")
        if self.lane not in LANES:
            raise ValueError("market-data event lane is invalid")
        if not isinstance(self.record, MarketDataRecord):
            raise TypeError("market-data event record must be a canonical MarketDataRecord")
        if self.instrument_key != self.record.instrument.value:
            raise ValueError("market-data event instrument identity does not match its record")
        if not self.event_id or self.partition < 0 or self.owner_generation < 0:
            raise ValueError("market-data event identity and generation fields are invalid")


def _invoke_admission_handler(handler, work, *, lane: str, enqueued_ns: int):
    """Keep transport delay hints local to this admission, including nested calls."""
    grouped = isinstance(work, tuple)
    if grouped == MICROBATCH_DISPATCH.get():
        return _invoke_with_age_hints(handler, work, lane, enqueued_ns)
    token = MICROBATCH_DISPATCH.set(grouped)
    try:
        return _invoke_with_age_hints(handler, work, lane, enqueued_ns)
    finally:
        MICROBATCH_DISPATCH.reset(token)


def _invoke_with_age_hints(handler, work, lane, enqueued_ns):
    delayed = lane == "options" and monotonic_ns() - enqueued_ns >= OPTION_BACKLOG_AGE_NS
    catchup = delayed and isinstance(work, tuple) and len(work) > MAX_OTHER_MICROBATCH_SIZE
    if (lane == "options" and not delayed and not OPTIONS_BACKLOG.get()
            and not CORE_ADMISSION_ENQUEUED_NS.get() and not OPTIONS_CATCHUP_BATCH.get()):
        return handler(work)
    option_token = OPTIONS_BACKLOG.set(delayed)
    token = CORE_ADMISSION_ENQUEUED_NS.set(0 if lane == "options" else enqueued_ns)
    catchup_token = (OPTIONS_CATCHUP_BATCH.set(catchup)
                     if catchup or OPTIONS_CATCHUP_BATCH.get() else None)
    try:
        return handler(work)
    finally:
        if catchup_token is not None:
            OPTIONS_CATCHUP_BATCH.reset(catchup_token)
        CORE_ADMISSION_ENQUEUED_NS.reset(token)
        OPTIONS_BACKLOG.reset(option_token)


def _percentile_ms(samples: deque[int], percentile: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, int(ceil((percentile / 100.0) * len(ordered))) - 1))
    return round(ordered[index] / 1_000_000.0, 3)


@lru_cache(maxsize=4096)
def _partition_index(instrument_key: str, partition_count: int) -> int:
    digest = blake2b(instrument_key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % partition_count


@lru_cache(maxsize=512)
def _decode_feed_epoch(provider_session_id: str) -> tuple[str, str, int] | None:
    parts = provider_session_id.split(":")
    if len(parts) < 4:
        return None
    try:
        mode, shard, generation = int(parts[-3]), int(parts[-2]), int(parts[-1])
    except (TypeError, ValueError):
        return None
    if mode < 1 or shard < 0 or generation < 1:
        return None
    return parts[0], f"{mode}:{shard}", generation


def _feed_epoch(provider_session_id: str | None) -> tuple[str, str, int] | None:
    """Decode manager-issued process/group/generation fencing metadata."""
    if not provider_session_id:
        return None
    return _decode_feed_epoch(str(provider_session_id))


def _lane_for(record: Any) -> str | None:
    kind = getattr(getattr(record, "instrument_type", None), "value", None)
    return _INSTRUMENT_LANE.get(str(kind or "").strip().lower())


@dataclass
class _Resumption:
    event: MarketDataEvent
    admission: DeferredAdmission
    started_ns: int
    ready_ns: int = 0


@dataclass
class _BatchResumption:
    events: tuple[MarketDataEvent, ...]
    admission: DeferredBatchAdmission
    started_ns: int
    ready_ns: int = 0


class _KeyedLaneQueue:
    """Bounded FIFO per instrument with a work-conserving, fair ready-key queue.

    A key is ready exactly once or owned by exactly one worker; no worker
    can obtain its next event before the previous handler *and callbacks*
    finish. Distinct keys can use any idle worker in the same lane.
    Pending and active resources are bounded separately by queue capacity
    and the fixed active-key budget. Empty keys are removed immediately.
    ACK completions have bounded priority over eligible new keys.
    """

    def __init__(self, capacity: int, partitions: int, active_limit: int, batch_limit: int = 1,
                 *, catchup_batch_limit: int | None = None, catchup_depth: int = 0,
                 backlog_batch_only: bool = False):
        self._capacity = capacity
        self._active_limit = active_limit
        self._batch_limit = batch_limit
        self._catchup_batch_limit = catchup_batch_limit or batch_limit
        self._catchup_depth = catchup_depth
        self._backlog_batch_only = backlog_batch_only
        self._catchup_claims = 0
        self._catchup_events = 0
        self._completed: deque[_Resumption | _BatchResumption] = deque()
        self._condition = Condition()
        self._pending: dict[str, deque[MarketDataEvent]] = {}
        self._ready: deque[str] = deque()
        self._active: dict[str, MarketDataEvent | tuple[MarketDataEvent, ...]] = {}
        self._arrival_order: OrderedDict[int, MarketDataEvent] = OrderedDict()
        self._partition_depths = [0] * partitions
        self._completion_streak = 0
        self._completion_dispatches = 0
        self._completion_wait_max_ns = 0
        self._completion_wait_total_ns = 0
        self._fair_new_claims = 0

    def _new_claim_eligible(self) -> bool:
        return bool(self._ready) and len(self._active) < self._active_limit

    def put_nowait(self, event: MarketDataEvent) -> int:
        key = event.instrument_key
        with self._condition:
            if len(self._arrival_order) >= self._capacity:
                raise Full
            pending = self._pending.get(key)
            if pending is None:
                pending = self._pending[key] = deque()
                if key not in self._active:
                    self._ready.append(key)
                    if self._new_claim_eligible():
                        self._condition.notify()
            pending.append(event)
            self._arrival_order[id(event)] = event
            self._partition_depths[event.partition] += 1
            return len(self._arrival_order)

    def get(self, timeout: float | None, *, stop: Event | None = None,
            drain_active: bool = False) -> MarketDataEvent | _Resumption | tuple[MarketDataEvent, ...] | _BatchResumption:
        # Production keyed workers sleep until actual ready work, ACK, or
        # retirement. Timed get remains available to tests and other callers.
        # A non-returning receipt must still retain ownership on shutdown.
        if timeout is None and stop is None:
            raise ValueError("unbounded keyed wait requires a retirement event")
        deadline = monotonic() + timeout if timeout is not None else None
        with self._condition:
            while not self._completed and not self._new_claim_eligible():
                if (stop is not None and stop.is_set() and not self._arrival_order
                        and (not drain_active or not self._active)):
                    raise Empty
                if deadline is None:
                    self._condition.wait()
                else:
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        raise Empty
                    self._condition.wait(remaining)
            if self._completed and (not self._new_claim_eligible() or self._completion_streak < _COMPLETION_BURST):
                work = self._completed.popleft()
                # Saturate the counter even when no new claim is eligible.
                self._completion_streak = min(_COMPLETION_BURST, self._completion_streak + 1)
                wait_ns = max(0, monotonic_ns() - work.ready_ns)
                self._completion_dispatches += 1
                self._completion_wait_total_ns += wait_ns
                self._completion_wait_max_ns = max(self._completion_wait_max_ns, wait_ns)
                return work
            if self._completed:
                self._fair_new_claims += 1
            self._completion_streak = 0
            key = self._ready.popleft()
            pending = self._pending[key]
            event = pending.popleft()
            if self._batch_limit == 1:
                claimed = event
                del self._arrival_order[id(event)]
                self._partition_depths[event.partition] -= 1
            else:
                group = [event]
                # Keep each claim within one owner/provider epoch. A newer
                # epoch stays queued until the old claim reconciles its ACK.
                limit = self._batch_limit
                if self._backlog_batch_only and (
                        not pending or monotonic_ns() - event.enqueued_at_ns < OPTION_BACKLOG_AGE_NS):
                    # Legacy single-receipt profiles keep their original
                    # fast path. Only an already queued and aged same-key
                    # prefix can use bounded catch-up; never wait to fill it.
                    limit = 1
                if (not self._backlog_batch_only and self._catchup_batch_limit > limit
                        # A hot key can have a full aged prefix below the
                        # aggregate burst threshold. Drain without another
                        # IPC round trip; never wait to fill a batch.
                        and (len(self._arrival_order) >= self._catchup_depth
                             or len(pending) >= limit)
                        and monotonic_ns() - event.enqueued_at_ns >= OPTION_BACKLOG_AGE_NS):
                    limit = self._catchup_batch_limit
                while pending and len(group) < limit:
                    candidate = pending[0]
                    if (candidate.provider_session_id != event.provider_session_id
                            or candidate.owner_generation != event.owner_generation):
                        break
                    group.append(pending.popleft())
                claimed = tuple(group)
                if len(claimed) > (1 if self._backlog_batch_only else self._batch_limit):
                    self._catchup_claims += 1
                    self._catchup_events += len(claimed)
                for item in claimed:
                    del self._arrival_order[id(item)]
                    self._partition_depths[item.partition] -= 1
            if not pending:
                del self._pending[key]
            self._active[key] = claimed
            return claimed

    def _schedule_completions(self, work: tuple[_Resumption | _BatchResumption, ...]) -> None:
        # Each settled receipt owns one notification. Batch lane-local ACKs
        # under one condition acquisition; no user/state work under this lock.
        ready_ns = monotonic_ns()
        with self._condition:
            for item in work:
                item.ready_ns = ready_ns
            self._completed.extend(work)
            self._condition.notify(len(work))

    def defer(self, event: MarketDataEvent, admission: DeferredAdmission, started_ns: int) -> None:
        # Never register under the queue condition: an already-resolved
        # receipt invokes its wakeup inline. Only the lane workers resume it.
        admission.ticket._notify_when_done(AdmissionWakeup(
            self._schedule_completions, _Resumption(event, admission, started_ns)))

    def defer_batch(self, events: tuple[MarketDataEvent, ...], admission: DeferredBatchAdmission, started_ns: int) -> None:
        admission.ticket._notify_when_done(AdmissionWakeup(
            self._schedule_completions, _BatchResumption(events, admission, started_ns)))

    def task_done(self, event: MarketDataEvent | tuple[MarketDataEvent, ...], *, stop: Event | None = None) -> None:
        key = (event[0] if isinstance(event, tuple) else event).instrument_key
        with self._condition:
            if self._active.get(key) is not event:
                raise RuntimeError("keyed dispatch ownership mismatch")
            del self._active[key]
            if key in self._pending:
                # Round robin across eligible keys. A hot key cannot monopolize
                # a worker while older ready keys are waiting.
                self._ready.append(key)
            if stop is not None and stop.is_set() and not self._arrival_order and not self._active:
                # Last retiring claim releases every sleeping peer, including
                # workers waiting for a deferred receipt to finish.
                self._condition.notify_all()
            elif self._new_claim_eligible():
                self._condition.notify()

    def wake_for_retirement(self) -> None:
        # The caller sets the generation's Event before acquiring this
        # condition. A worker either observes that Event or receives a wakeup.
        with self._condition:
            self._condition.notify_all()

    def qsize(self) -> int:
        with self._condition:
            return len(self._arrival_order)

    def empty(self) -> bool:
        return self.qsize() == 0

    def has_active_claims(self) -> bool:
        with self._condition:
            return bool(self._active)

    def discard_pending(self) -> int:
        """Discard only unstarted events. Active keys stay owned until return."""
        with self._condition:
            discarded = len(self._arrival_order)
            self._pending.clear()
            self._arrival_order.clear()
            self._ready.clear()
            self._completion_streak = 0
            self._partition_depths[:] = [0] * len(self._partition_depths)
            self._condition.notify_all()
            return discarded

    def retire_orphaned_claims(self) -> int:
        """Caller has proved all old lane workers exited; no active owner remains."""
        with self._condition:
            if self._arrival_order or self._ready or self._pending or self._completed:
                raise RuntimeError("discard pending events before retiring claims")
            count = sum(len(work) if isinstance(work, tuple) else 1 for work in self._active.values())
            self._active.clear()
            return count

    def diagnostics(self, now_ns: int) -> dict[str, Any]:
        with self._condition:
            oldest = next(iter(self._arrival_order.values()), None)
            return {
                "queue_depth": len(self._arrival_order),
                "partition_queue_depths": list(self._partition_depths),
                "partition_depth_semantics": "LOGICAL_HASH_BUCKETS",
                "oldest_queued_age_ns": max(0, now_ns-oldest.enqueued_at_ns) if oldest else 0,
                "ready_keys": len(self._ready),
                "active_keys": len(self._active),
                "active_key_capacity": self._active_limit,
                "active_event_capacity": self._active_limit * self._catchup_batch_limit,
                "active_events": sum(len(work) if isinstance(work, tuple) else 1 for work in self._active.values()),
                "microbatch_limit": self._batch_limit,
                "backlog_batch_only": self._backlog_batch_only,
                "catchup_microbatch_limit": self._catchup_batch_limit,
                "catchup_claims": self._catchup_claims,
                "catchup_events": self._catchup_events,
                "ready_completions": len(self._completed),
                "completion_burst_limit": _COMPLETION_BURST,
                "completion_dispatches": self._completion_dispatches,
                "completion_wait_total_ns": self._completion_wait_total_ns,
                "completion_wait_max_ns": self._completion_wait_max_ns,
                "fair_new_claims": self._fair_new_claims,
                "waiting_keys": len(self._pending),
            }


class SharedIndexEventTransport:
    """Three isolated lanes with bounded FIFO dispatch and fixed worker counts.

    Capacity refusals reject only newly offered events, preserving the accepted
    FIFO. Handler and integrity faults fence the affected lane. Provider
    sequence gaps are sent to a separate bounded control-plane recovery worker;
    duplicate and out-of-order provider sequences are rejected before dispatch.
    """

    def __init__(
        self,
        handler: Callable[[MarketDataEvent], Any],
        *,
        capacity_per_lane: int = 2048,
        partitions_per_lane: int = 4,
        partition_counts: Mapping[str, int] | None = None,
        keyed_dispatch: bool = False,
        continuation_limits: Mapping[str, int] | None = None,
        batch_handler: Callable[[tuple[MarketDataEvent, ...]], Any] | None = None,
        synchronous_batch_handler: Callable[[tuple[MarketDataEvent, ...]], Any] | None = None,
        microbatch_limits: Mapping[str, int] | None = None,
        backlog_batch_only: bool = False,
        handler_stall_seconds: float = 15.0,
        on_sequence_gap: Callable[..., Any] | None = None,
        on_sequence_observation: Callable[..., Any] | None = None,
        on_ingress_accepted: Callable[[MarketDataEvent], None] | None = None,
        on_live_ingress: Callable[[MarketDataEvent], None] | None = None,
    ) -> None:
        if not callable(handler):
            raise TypeError("handler must be callable")
        if isinstance(capacity_per_lane, bool) or not isinstance(capacity_per_lane, int) or capacity_per_lane < 1:
            raise ValueError("capacity_per_lane must be a positive integer")
        if isinstance(partitions_per_lane, bool) or not isinstance(partitions_per_lane, int) or partitions_per_lane < 1:
            raise ValueError("partitions_per_lane must be a positive integer")
        if partition_counts is None and partitions_per_lane > capacity_per_lane:
            raise ValueError("partitions_per_lane cannot exceed capacity_per_lane")
        counts = dict.fromkeys(LANES, partitions_per_lane)
        if partition_counts is not None:
            if not isinstance(partition_counts, Mapping) or set(partition_counts) != set(LANES):
                raise ValueError("partition_counts must specify exactly all three lanes")
            if any(type(value) is not int
                   or not 1 <= value <= min(
                       PRODUCTION_SYNC_PARTITION_COUNTS["options"] if lane == "options" else 16,
                       capacity_per_lane)
                   for lane, value in partition_counts.items()):
                raise ValueError("partition count exceeds bounded lane-specific worker or queue capacity")
            counts = dict(partition_counts)
        if (
            isinstance(handler_stall_seconds, bool)
            or not isinstance(handler_stall_seconds, (int, float))
            or not isfinite(handler_stall_seconds)
            or handler_stall_seconds <= 0
        ):
            raise ValueError("handler_stall_seconds must be finite and positive")
        self._handler_stall_ns = int(handler_stall_seconds * 1_000_000_000)
        self._handler = handler
        self._on_sequence_gap = on_sequence_gap
        self._on_sequence_observation = on_sequence_observation
        self._on_ingress_accepted = on_ingress_accepted
        self._on_live_ingress = on_live_ingress
        # Primary receives a different continuity stream from the durable
        # transport during an outage. Neither cursor can authorize the other.
        self._live_sequence_tracker = ProviderSequenceTracker() if on_live_ingress else None
        self._live_epochs = {}
        self._live_recent = OrderedDict()
        self._capacity_per_lane = capacity_per_lane
        self._partitions_per_lane = partitions_per_lane
        self._partition_counts = counts
        if type(keyed_dispatch) is not bool:
            raise ValueError("keyed_dispatch must be boolean")
        self._keyed_dispatch = keyed_dispatch
        if continuation_limits is not None:
            if not keyed_dispatch or not isinstance(continuation_limits, Mapping) or set(continuation_limits) != set(LANES):
                raise ValueError("continuations require keyed dispatch and exactly three lane limits")
            if any(type(limit) is not int or not counts[lane] <= limit <= 128
                   for lane, limit in continuation_limits.items()):
                raise ValueError("continuation limits must be between worker count and 128")
        self._continuation_limits = dict(continuation_limits) if continuation_limits is not None else None
        active_limits = self._continuation_limits or counts
        if synchronous_batch_handler is not None:
            if batch_handler is not None or self._continuation_limits is not None:
                raise ValueError("synchronous batch handler cannot use continuation mode")
            if not keyed_dispatch:
                raise ValueError("synchronous batch handler requires keyed dispatch")
        grouped_handler = batch_handler if synchronous_batch_handler is None else synchronous_batch_handler
        if (grouped_handler is None) != (microbatch_limits is None):
            raise ValueError("microbatch handler and limits must be configured together")
        if microbatch_limits is not None and (
            not callable(grouped_handler) or (self._continuation_limits is None and synchronous_batch_handler is None)
            or not isinstance(microbatch_limits, Mapping) or set(microbatch_limits) != set(LANES)
            or any(type(limit) is not int or not 2 <= limit <= (
                MAX_FUTURES_MICROBATCH_SIZE if lane == "futures" else MAX_OTHER_MICROBATCH_SIZE
            ) for lane, limit in microbatch_limits.items())
        ):
            raise ValueError("microbatch requires continuation or explicit synchronous batch mode and lane limits between 2 and 8 (futures: 2 and 16)")
        if type(backlog_batch_only) is not bool or (backlog_batch_only and grouped_handler is None):
            raise ValueError("backlog-only batching requires a configured durable batch handler")
        self._backlog_batch_only = backlog_batch_only
        self._batch_handler = grouped_handler
        self._synchronous_batch_admission = synchronous_batch_handler is not None
        self._microbatch_limits = dict(microbatch_limits) if microbatch_limits is not None else None
        group_limits = self._microbatch_limits or dict.fromkeys(LANES, 1)
        # Only the existing production continuation profile gets the burst
        # reserve and catch-up policy. Smaller custom/test configurations and
        # synchronous or fixed FIFO transports preserve their exact bounds.
        production_catchup = (not backlog_batch_only and capacity_per_lane == PRODUCTION_PENDING_CAPACITY
                              and keyed_dispatch and self._continuation_limits == PRODUCTION_CONTINUATION_LIMITS
                              and self._microbatch_limits == PRODUCTION_MICROBATCH_LIMITS
                              and counts == PRODUCTION_PARTITION_COUNTS)
        self._lane_capacity = dict.fromkeys(LANES, capacity_per_lane)
        if production_catchup:
            self._lane_capacity["options"] += PRODUCTION_OPTIONS_RESERVE
        # Each partition may borrow unused capacity from its own lane. Queue
        # admission under _lock enforces the aggregate bound; workers only
        # remove entries concurrently. A hot instrument must not fence a lane
        # merely because its fixed hash bucket is full while others are empty.
        self._queues = {
            lane: ((_KeyedLaneQueue(self._lane_capacity[lane], counts[lane], active_limits[lane],
                                    group_limits[lane],
                                    catchup_batch_limit=(MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE
                                                         if production_catchup and lane == "options" else None),
                                    catchup_depth=PRODUCTION_OPTIONS_CATCHUP_DEPTH,
                                    backlog_batch_only=backlog_batch_only),) if keyed_dispatch
                   else tuple(Queue(maxsize=self._lane_capacity[lane]) for _ in range(counts[lane])))
            for lane in LANES
        }
        self._lock = Lock()
        self._running = False
        # Lifecycle operations serialize independently of the ingress lock.
        # Recovery waits only for the affected lane and never holds _lock
        # while joining a handler or performing external work.
        self._lifecycle_lock = Lock()
        self._lane_stops = {lane: Event() for lane in LANES}
        self._recovering: set[str] = set()
        self._workers: list[Thread] = []
        self._epochs: dict[tuple[str, str], tuple[str, int]] = {}
        self._overflowed: set[str] = set()
        # A failed state/journal handler is a lane integrity fault. Do not
        # continue publishing later observations as if the missing event had
        # been processed; the supervisor must retire every worker
        # in that lane before admitting a replacement.
        self._handler_failed: set[str] = set()
        self._metrics = {
            lane: {
                "accepted": 0, "processed": 0, "handler_attempts": 0,
                "in_flight": 0, "stale_epoch_rejected": 0,
                "epoch_verified_observations": 0, "epoch_unverifiable_observations": 0,
                "provider_sequence_duplicate_rejected": 0,
                "provider_sequence_exact_duplicate_rejected": 0,
                "provider_sequence_unverified_duplicate_rejected": 0,
                "provider_sequence_out_of_order_rejected": 0,
                "provider_sequence_callback_errors": 0,
                "primary_ingress_validated": 0, "primary_ingress_exact_duplicates": 0,
                "primary_ingress_integrity_rejected": 0, "primary_ingress_callback_errors": 0,
                "durable_only_sequence_gaps": 0,
                "overflow_events": 0, "overflow_rejected": 0,
                "overflow_discarded": 0, "handler_errors": 0,
                "handler_failure_discarded": 0, "handler_failure_rejected": 0,
                "shutdown_discarded": 0,
                "recovery_discarded": 0, "recovery_rejected": 0,
                "orphaned_claims_discarded": 0,
                "recovery_attempts": 0, "recovery_completed": 0,
                "recovery_waits": 0, "recovery_start_errors": 0,
                "handler_declined": 0,
                "ingress_to_handler_completion_count": 0,
                "ingress_to_handler_completion_clock_unavailable": 0,
                "ingress_to_handler_completion_over_500ms": 0,
                "ingress_to_handler_completion_max_ns": 0,
                "deferred_admissions": 0, "deferred_in_flight": 0,
                "deferred_highwater": 0, "deferred_resumed": 0,
                "deferred_fenced": 0, "deferred_wait_max_ns": 0,
                "microbatch_claims": 0, "microbatch_events": 0,
                "microbatch_multi_claims": 0, "microbatch_max_size": 0,
                "queue_high_watermark": 0,
                "max_queue_lag_ns": 0, "last_queue_lag_ns": 0,
                "worker_service_total_ns": 0, "worker_service_max_ns": 0,
                "worker_service_last_ns": 0, "worker_service_completed": 0,
            }
            for lane in LANES
        }
        self._last_error: dict[str, str | None] = {lane: None for lane in LANES}
        self._last_out_of_order_sequence: dict[str, dict[str, Any] | None] = {lane: None for lane in LANES}
        self._out_of_order_exchange_time_counts = {
            lane: {"NEWER": 0, "SAME": 0, "OLDER": 0, "UNVERIFIABLE": 0}
            for lane in LANES
        }
        self._lane_generation = {lane: 0 for lane in LANES}
        self._last_recovery: dict[str, dict[str, Any] | None] = {lane: None for lane in LANES}
        self._sequence_tracker = ProviderSequenceTracker()
        # Only retain one recently admitted record per instrument. Eviction or
        # missing exchange time means a repeat cannot be verified as exact.
        self._recent_admitted: OrderedDict[str, MarketDataRecord] = OrderedDict()
        self._recent_admitted_limit = max(64, min(2048, capacity_per_lane * len(LANES)))
        self._inflight_started_ns: dict[str, dict[int, int]] = {lane: {} for lane in LANES}
        self._queue_wait_samples_ns: dict[str, deque[int]] = {lane: deque(maxlen=512) for lane in LANES}
        self._worker_service_samples_ns: dict[str, deque[int]] = {lane: deque(maxlen=512) for lane in LANES}
        self._ingress_completion_samples_ns = {lane: deque(maxlen=512) for lane in LANES}
        self._callback_to_admission_samples_ns: dict[str, deque[int]] = {lane: deque(maxlen=512) for lane in LANES}

    def _start_lane_workers_locked(self, lane: str) -> None:
        """Start a new generation only after all previous lane workers exited."""
        stop = Event()
        self._lane_stops[lane] = stop
        self._lane_generation[lane] += 1
        try:
            for partition in range(self._partition_counts[lane]):
                queue = self._queues[lane][0 if self._keyed_dispatch else partition]
                worker = Thread(
                    target=self._run_microbatch_partition if self._microbatch_limits is not None else self._run_partition,
                    args=(lane, partition, queue, stop),
                    name=f"shared-index-events-{lane}-{partition}",
                    daemon=True,
                )
                worker.start()
                self._workers.append(worker)
        except BaseException:
            # Keep every actually started thread tracked. Never join under
            # the ingress lock (a just-started worker may need it to exit).
            self._signal_lane_stop(lane)
            raise

    def start(self) -> None:
        with self._lifecycle_lock, self._lock:
            if self._running:
                return
            if any(worker.is_alive() for worker in self._workers):
                raise RuntimeError("event transport cannot restart while a previous worker is still alive")
            if any(not queue.empty() for lane_queues in self._queues.values() for queue in lane_queues):
                raise RuntimeError("event transport cannot start with retained queued events")
            if (any(self._metrics[lane]["in_flight"] for lane in LANES)
                    or (self._keyed_dispatch and any(self._queues[lane][0].has_active_claims() for lane in LANES))):
                raise RuntimeError("event transport cannot start with unresolved in-flight ownership")
            self._workers.clear()
            self._overflowed.clear()
            self._handler_failed.clear()
            self._recovering.clear()
            self._epochs.clear()
            self._recent_admitted.clear()
            if self._on_live_ingress is not None:
                self._live_sequence_tracker = ProviderSequenceTracker()
                self._live_epochs.clear()
                self._live_recent.clear()
            for lane in LANES:
                self._last_error[lane] = None
            try:
                for lane in LANES:
                    self._start_lane_workers_locked(lane)
            except BaseException:
                self._stop_all_lanes()
                raise
            self._running = True

    def _lane_workers_locked(self, lane: str) -> list[Thread]:
        return [worker for worker in self._workers if f"-{lane}-" in worker.name]

    def _lane_status_locked(self, lane: str, now_ns: int, *, live_workers=None, oldest_inflight=None) -> str:
        if not self._running:
            return "STOPPED"
        if lane in self._recovering:
            return "DEGRADED_RECOVERING"
        if lane in self._overflowed:
            return "DEGRADED_OVERFLOW"
        if lane in self._handler_failed:
            return "DEGRADED_HANDLER"
        if live_workers is None:
            live_workers = sum(worker.is_alive() for worker in self._lane_workers_locked(lane))
        if live_workers != self._partition_counts[lane]:
            return "DEGRADED_WORKER_EXIT"
        if oldest_inflight is None:
            oldest_inflight = self._oldest_inflight_locked(lane, now_ns)
        if oldest_inflight >= self._handler_stall_ns:
            return "DEGRADED_HANDLER_STALL"
        return "RUNNING"

    def _oldest_inflight_locked(self, lane: str, now_ns: int) -> int:
        oldest = min(self._inflight_started_ns[lane].values(), default=None)
        return max(0, now_ns - oldest) if oldest is not None else 0

    def _discard_lane_locked(self, lane: str, metric: str) -> None:
        for queue in self._queues[lane]:
            if self._keyed_dispatch:
                self._metrics[lane][metric] += queue.discard_pending()
                continue
            while True:
                try:
                    queue.get_nowait()
                except Empty:
                    break
                else:
                    queue.task_done()
                    self._metrics[lane][metric] += 1

    def recover_lane(self, lane: str, *, timeout: float = 0.25) -> dict[str, Any]:
        """Fence one degraded lane, retire old workers, and reopen only that lane.

        A blocked Python thread cannot be killed safely. Return PENDING instead
        of creating an overlapping generation or resetting the healthy engine.
        Any discarded/rejected observations remain visible as local delivery loss;
        a worker restart is not historical market-data replay.
        """
        if lane not in LANES:
            raise ValueError("unknown event transport lane")
        if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or not isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and nonnegative")
        with self._lifecycle_lock:
            with self._lock:
                status = self._lane_status_locked(lane, monotonic_ns())
                if status not in LANE_RECOVERY_STATUSES:
                    return {"lane": lane, "status": "NO_ACTION", "lane_status": status}
                if lane not in self._recovering:
                    self._recovering.add(lane)
                    self._metrics[lane]["recovery_attempts"] += 1
                    self._last_recovery[lane] = {
                        "reason": status, "started_at_ns": time_ns(),
                        "generation_before": self._lane_generation[lane],
                        "state": "RETIRING",
                    }
                    self._last_error[lane] = f"{status}; lane fenced pending retirement"
                self._signal_lane_stop(lane)
                self._discard_lane_locked(lane, "recovery_discarded")
                workers = tuple(self._lane_workers_locked(lane))
            deadline = monotonic_ns() + int(timeout * 1_000_000_000)
            for worker in workers:
                worker.join(timeout=max(0.0, (deadline - monotonic_ns()) / 1_000_000_000))
            with self._lock:
                # A previous handler may still own state/journal work. It
                # must return before new workers are permitted to publish.
                if (any(worker.is_alive() for worker in workers)
                        or self._metrics[lane]["in_flight"]):
                    self._metrics[lane]["recovery_waits"] += 1
                    self._last_recovery[lane]["state"] = "WAITING_OLD_WORKERS"
                    return {"lane": lane, "status": "PENDING_OLD_WORKERS", "lane_status": "DEGRADED_RECOVERING"}
                self._workers = [worker for worker in self._workers if worker not in workers]
                self._discard_lane_locked(lane, "recovery_discarded")
                if self._keyed_dispatch:
                    self._metrics[lane]["orphaned_claims_discarded"] += self._queues[lane][0].retire_orphaned_claims()
                try:
                    self._start_lane_workers_locked(lane)
                except Exception as exc:
                    self._metrics[lane]["recovery_start_errors"] += 1
                    self._last_error[lane] = f"lane worker start failed: {type(exc).__name__}: {exc}"[:240]
                    self._last_recovery[lane]["state"] = "WORKER_START_FAILED"
                    return {"lane": lane, "status": "RETRY_START_FAILED", "lane_status": "DEGRADED_RECOVERING"}
                # Retain provider epoch and sequence knowledge across a local
                # worker restart. No broker session, subscription, state cache
                # or unaffected lane generation is replaced.
                self._overflowed.discard(lane)
                self._handler_failed.discard(lane)
                self._recovering.discard(lane)
                self._last_error[lane] = None
                self._metrics[lane]["recovery_completed"] += 1
                self._last_recovery[lane].update({
                    "state": "RECOVERED", "completed_at_ns": time_ns(),
                    "generation_after": self._lane_generation[lane],
                })
                return {"lane": lane, "status": "RECOVERED", "lane_status": "RUNNING"}

    def _partition_for(self, instrument_key: str, lane: str) -> int:
        return _partition_index(instrument_key, self._partition_counts[lane])

    @staticmethod
    def _event_id(
        record: MarketDataRecord,
        instrument_key: str,
        session_id: str | None,
        sequence: int | None,
        receive_fallback_ns: int,
    ) -> str:
        if session_id and sequence is not None:
            return f"{session_id}:{instrument_key}:{sequence}"
        if type(record) is MarketDataRecord:
            receive_id = record.received_at_wall_ns or record.received_at_monotonic_ns or receive_fallback_ns
        else:
            receive_id = (
                getattr(record, "received_at_wall_ns", None)
                or getattr(record, "received_at_monotonic_ns", None)
                or receive_fallback_ns
            )
        return f"{session_id or 'unknown'}:{instrument_key}:receive:{receive_id}"

    def enqueue(self, record: Any, *, owner_generation: int = 0) -> bool:
        """Compatibility boolean: only actually enqueued events are True."""
        return self.enqueue_result(record, owner_generation=owner_generation) is TransportAdmission.ACCEPTED

    def _offer_live_ingress_locked(self, record, lane, partition, instrument_key,
                                   session_id, sequence, decoded_epoch, now_ns, owner_generation):
        """Validate broker order independently before any recorder capacity/fence.

        Runs under the same ingress mutex as the durable admission path. Only
        immutable records enter the primary projection, never a bypass callback.
        """
        if self._on_live_ingress is None:
            return
        status = "STALE_EPOCH"
        current_epoch = (self._live_epochs.get((lane, decoded_epoch[1]))
                         if decoded_epoch is not None else None)
        if (current_epoch is None or current_epoch[0] != decoded_epoch[0]
                or decoded_epoch[2] >= current_epoch[1]):
            if decoded_epoch is not None:
                self._live_epochs[(lane, decoded_epoch[1])] = (decoded_epoch[0], decoded_epoch[2])
            result = self._live_sequence_tracker.observe(
                instrument_key, session_id, sequence, exchange_timestamp_ns=record.exchange_timestamp_ns)
            status = result["status"]
            if status == "DUPLICATE":
                previous = self._live_recent.get(instrument_key)
                if (previous is not None and record.exchange_timestamp_ns is not None
                        and previous.provider_session_id == session_id
                        and previous.provider_sequence_number == sequence
                        and _same_source_content(record, previous)):
                    self._metrics[lane]["primary_ingress_exact_duplicates"] += 1
                    return {"status": "EXACT_DUPLICATE"}
        else:
            result = {}
        if status in {"GAP", "DUPLICATE", "OUT_OF_ORDER", "STALE_EPOCH"}:
            self._metrics[lane]["primary_ingress_integrity_rejected"] += 1
            if status != "GAP":
                return {**result, "status": status}
        else:
            self._metrics[lane]["primary_ingress_validated"] += 1
            if sequence is not None and session_id:
                self._live_recent[instrument_key] = record
                self._live_recent.move_to_end(instrument_key)
                if len(self._live_recent) > self._recent_admitted_limit:
                    self._live_recent.popitem(last=False)
        event = MarketDataEvent(
            lane=lane, partition=partition, instrument_key=instrument_key,
            event_id=self._event_id(record, instrument_key, session_id, sequence, now_ns),
            provider_session_id=session_id, provider_sequence_number=sequence,
            feed_epoch=(f"{decoded_epoch[0]}:{decoded_epoch[1]}:{decoded_epoch[2]}" if decoded_epoch else "unfenced"),
            record=record, enqueued_at_ns=now_ns, owner_generation=owner_generation,
            sequence_status=status, sequence_previous=result.get("previous"),
            sequence_current=result.get("current"),
            epoch_status="VERIFIED" if decoded_epoch is not None else "UNVERIFIABLE")
        try:
            self._on_live_ingress(event)
        except Exception:
            self._metrics[lane]["primary_ingress_callback_errors"] += 1
        return {**result, "status": status}

    def enqueue_result(self, record: Any, *, owner_generation: int = 0) -> TransportAdmission:
        """Distinguish a verified exact duplicate from every other rejection."""
        if type(record) is MarketDataRecord and type(record.instrument) is InstrumentKey:
            kind = record.instrument_type.value
            lane = _INSTRUMENT_LANE.get(kind)
            instrument_key = record.instrument.value
            session_id = record.provider_session_id
            sequence = record.provider_sequence_number
        else:
            # Retain the public boundary's existing defensive behavior for
            # malformed/duck-typed inputs and dataclass subclasses.
            lane = _lane_for(record)
            instrument = getattr(record, "instrument", None)
            instrument_key = str(getattr(instrument, "value", "") or "")
            if lane is None or not instrument_key:
                return TransportAdmission.REJECTED
            kind = str(getattr(getattr(record, "instrument_type", None), "value", "")).lower()
            session_id = getattr(record, "provider_session_id", None)
            sequence = getattr(record, "provider_sequence_number", None)
        if lane is None or not instrument_key:
            return TransportAdmission.REJECTED
        # Enforce the Angel One protocol contract at the transport boundary too:
        # index packets do not carry a usable provider sequence number.
        if kind == "index" and sequence is not None:
            try:
                record = replace(record, provider_sequence_number=None)
            except (TypeError, ValueError):
                return TransportAdmission.REJECTED
            sequence = None
        decoded_epoch = _feed_epoch(session_id)
        partition = self._partition_for(instrument_key, lane)
        now_ns = monotonic_ns()
        # Validate before observing the provider cursor. The admitted event
        # itself is constructed only once, after sequence disposition is known.
        if not isinstance(record, MarketDataRecord):
            raise TypeError("market-data event record must be a canonical MarketDataRecord")
        owner_generation = int(owner_generation)
        if owner_generation < 0:
            raise ValueError("market-data event identity and generation fields are invalid")
        sequence_status: dict[str, Any] | None = None
        with self._lock:
            if not self._running:
                return TransportAdmission.REJECTED
            wire_sequence = None
            if self._on_live_ingress is not None:
                wire_sequence = self._offer_live_ingress_locked(record, lane, partition, instrument_key,
                    session_id, sequence, decoded_epoch, now_ns, owner_generation)
            if lane in self._recovering:
                self._metrics[lane]["recovery_rejected"] += 1
                return TransportAdmission.LANE_FENCED
            if lane in self._overflowed:
                self._metrics[lane]["overflow_rejected"] += 1
                return TransportAdmission.LANE_FENCED
            if lane in self._handler_failed:
                self._metrics[lane]["handler_failure_rejected"] += 1
                return TransportAdmission.LANE_FENCED
            # A recorder outage must not erase the wire epoch/sequence fence.
            # Reject malformed old/conflicting source identities on the durable
            # path too, even when its independent cursor missed the newer frame.
            wire_status = wire_sequence.get("status") if wire_sequence else None
            if wire_status == "STALE_EPOCH":
                self._metrics[lane]["stale_epoch_rejected"] += 1
                return TransportAdmission.REJECTED
            if wire_status == "DUPLICATE":
                self._metrics[lane]["provider_sequence_duplicate_rejected"] += 1
                self._metrics[lane]["provider_sequence_unverified_duplicate_rejected"] += 1
                return TransportAdmission.REJECTED
            if wire_status == "OUT_OF_ORDER":
                self._metrics[lane]["provider_sequence_out_of_order_rejected"] += 1
                return TransportAdmission.REJECTED
            if decoded_epoch is not None:
                process_id, group_id, generation = decoded_epoch
                epoch_key = (lane, group_id)
                current = self._epochs.get(epoch_key)
                if current is not None and current[0] == process_id and generation < current[1]:
                    self._metrics[lane]["stale_epoch_rejected"] += 1
                    return TransportAdmission.REJECTED
                if current is None or current[0] != process_id or generation > current[1]:
                    self._epochs[epoch_key] = (process_id, generation)
            queue = self._queues[lane][0 if self._keyed_dispatch else partition]
            # Do not advance the provider admission cursor for a frame that
            # was rejected by the bounded queue before it ever entered it.
            depth_before = queue.qsize() if self._keyed_dispatch else sum(
                item.qsize() for item in self._queues[lane])
            exchange_ts = record.exchange_timestamp_ns
            if (depth_before >= self._lane_capacity[lane]
                    and not self._sequence_tracker.is_nonadvancing_sequence(
                        instrument_key, session_id, sequence, exchange_timestamp_ns=exchange_ts,
                    )):
                # Saturation is a capacity refusal, not an integrity fault.
                # Do not fence or discard already accepted FIFO work.
                # The rejected callback has NOT been durably admitted; callers
                # must account for it as rejected, never as a delivered tick.
                self._metrics[lane]["overflow_events"] += 1
                self._metrics[lane]["overflow_rejected"] += 1
                self._last_error[lane] = "bounded aggregate event lane queue full; callback rejected"
                return TransportAdmission.REJECTED
            sequence_status = self._sequence_tracker.observe(
                instrument_key, session_id, sequence, exchange_timestamp_ns=exchange_ts,
            )
            if decoded_epoch is None:
                self._metrics[lane]["epoch_unverifiable_observations"] += 1
            else:
                self._metrics[lane]["epoch_verified_observations"] += 1
            if sequence_status.get("status") == "DUPLICATE":
                self._metrics[lane]["provider_sequence_duplicate_rejected"] += 1
                previous = self._recent_admitted.get(instrument_key)
                if (
                    previous is not None
                    and record.exchange_timestamp_ns is not None
                    and previous.provider_session_id == session_id
                    and previous.provider_sequence_number == sequence
                    and _same_source_content(record, previous)
                ):
                    self._metrics[lane]["provider_sequence_exact_duplicate_rejected"] += 1
                    return TransportAdmission.EXACT_DUPLICATE_REJECTED
                # Same sequence alone is not proof of identical source content.
                self._metrics[lane]["provider_sequence_unverified_duplicate_rejected"] += 1
                return TransportAdmission.REJECTED
            if sequence_status.get("status") == "OUT_OF_ORDER":
                self._metrics[lane]["provider_sequence_out_of_order_rejected"] += 1
                # Keep the provider cursor and fail closed. The sample contains
                # numeric sequence/timestamp values: never expose broker session IDs
                # or instrument identifiers in health endpoints.
                previous_record = self._recent_admitted.get(instrument_key)
                previous_exchange_ns = (
                    previous_record.exchange_timestamp_ns
                    if previous_record is not None
                    and previous_record.provider_session_id == session_id
                    and previous_record.provider_sequence_number == sequence_status.get("previous")
                    else None
                )
                current_exchange_ns = getattr(record, "exchange_timestamp_ns", None)
                exchange_time_order = (
                    "UNVERIFIABLE"
                    if (type(previous_exchange_ns) is not int or previous_exchange_ns <= 0
                        or type(current_exchange_ns) is not int or current_exchange_ns <= 0)
                    else "NEWER" if current_exchange_ns > previous_exchange_ns
                    else "SAME" if current_exchange_ns == previous_exchange_ns
                    else "OLDER"
                )
                self._out_of_order_exchange_time_counts[lane][exchange_time_order] += 1
                self._last_out_of_order_sequence[lane] = {
                    "previous": sequence_status.get("previous"),
                    "current": sequence_status.get("current"),
                    "previous_exchange_timestamp_ns": previous_exchange_ns,
                    "current_exchange_timestamp_ns": current_exchange_ns,
                    "exchange_time_order": exchange_time_order,
                }
                return TransportAdmission.REJECTED
            # Keep durable admission continuity diagnostics separate from
            # broker-wire continuity. An otherwise valid observation missing
            # from the recorder does not prove a broker sequence gap and must
            # not trigger a snapshot/resubscribe across healthy sockets.
            event_sequence = sequence_status
            if wire_sequence is not None:
                if sequence_status.get("status") == "GAP" and wire_status != "GAP":
                    self._metrics[lane]["durable_only_sequence_gaps"] += 1
                event_sequence = ({"status": "GAP_UNVERIFIABLE"} if wire_status == "EXACT_DUPLICATE"
                                  else wire_sequence)
            # Carry the verified wire cursor/epoch directly in the final event.
            event = MarketDataEvent(
                lane=lane, partition=partition, instrument_key=instrument_key,
                event_id=self._event_id(record, instrument_key, session_id, sequence, now_ns),
                provider_session_id=session_id, provider_sequence_number=sequence,
                feed_epoch=(f"{decoded_epoch[0]}:{decoded_epoch[1]}:{decoded_epoch[2]}" if decoded_epoch else "unfenced"),
                record=record, enqueued_at_ns=now_ns, owner_generation=owner_generation,
                sequence_status=str(event_sequence.get("status", "GAP_UNVERIFIABLE")),
                sequence_previous=event_sequence.get("previous"),
                sequence_current=event_sequence.get("current"),
                epoch_status="VERIFIED" if decoded_epoch is not None else "UNVERIFIABLE",
            )
            try:
                inserted_depth = queue.put_nowait(event)
            except Full:
                # Saturation is a capacity refusal, not an integrity fault.
                # Do not fence or discard already accepted FIFO work.
                # The rejected callback has NOT been durably admitted; callers
                # must account for it as rejected, never as a delivered tick.
                self._metrics[lane]["overflow_events"] += 1
                self._metrics[lane]["overflow_rejected"] += 1
                self._last_error[lane] = "bounded aggregate event lane queue full; callback rejected"
                return TransportAdmission.REJECTED
            self._metrics[lane]["accepted"] += 1
            if sequence is not None and session_id:
                self._recent_admitted[instrument_key] = record
                self._recent_admitted.move_to_end(instrument_key)
                if len(self._recent_admitted) > self._recent_admitted_limit:
                    self._recent_admitted.popitem(last=False)
            depth = inserted_depth if self._keyed_dispatch else sum(item.qsize() for item in self._queues[lane])
            self._metrics[lane]["queue_high_watermark"] = max(
                self._metrics[lane]["queue_high_watermark"], depth
            )

            # Optional constant-time live projection admission, ordered with
            # the exact accepted ingress event. No state computation or I/O.
            # A projection fault must never revoke already accepted recorder work.
            if self._on_ingress_accepted is not None:
                try:
                    self._on_ingress_accepted(event)
                except Exception:
                    self._metrics[lane]["provider_sequence_callback_errors"] += 1

        # Recovery callbacks are dispatched by the partition worker only after
        # the state/journal handler confirms that this observation was accepted.
        return TransportAdmission.ACCEPTED

    def _event_fence_locked(self, event: MarketDataEvent) -> tuple[str, str] | None:
        lane = event.lane
        if lane in self._recovering:
            return "recovery_discarded", "lane_recovering"
        if lane in self._overflowed:
            return "overflow_discarded", "lane_overflow"
        if lane in self._handler_failed:
            return "handler_failure_discarded", "lane_handler_failed"
        decoded = _feed_epoch(event.provider_session_id)
        if decoded is not None:
            process_id, group_id, generation = decoded
            if self._epochs.get((lane, group_id)) != (process_id, generation):
                return "stale_epoch_rejected", "provider_epoch_retired"
        return None

    def _dispatch_sequence_callbacks(self, event: MarketDataEvent, lane: str) -> None:
        if event.sequence_status == "GAP" and self._on_sequence_gap is not None:
            try:
                self._on_sequence_gap(
                    event.record.instrument, session_id=event.provider_session_id,
                    previous_sequence=event.sequence_previous, current_sequence=event.sequence_current,
                )
            except Exception:
                with self._lock:
                    self._metrics[lane]["provider_sequence_callback_errors"] += 1
        if self._on_sequence_observation is not None:
            try:
                self._on_sequence_observation(
                    event.record.instrument, event.provider_session_id, event.provider_sequence_number,
                    event.sequence_status, event.record, event.event_id,
                )
            except Exception:
                with self._lock:
                    self._metrics[lane]["provider_sequence_callback_errors"] += 1

    def _finish_handler(self, event: MarketDataEvent, handler_accepted: Any) -> None:
        lane = event.lane
        with self._lock:
            self._metrics[lane]["processed"] += 1
            if handler_accepted is False:
                self._metrics[lane]["handler_declined"] += 1
        if handler_accepted is False:
            return
        self._dispatch_sequence_callbacks(event, lane)

    @staticmethod
    def _ingress_completion_ns(event, completed_ns):
        received = event.record.received_at_monotonic_ns
        if type(received) is not int or not 0 < received <= min(completed_ns, event.enqueued_at_ns):
            return None
        return completed_ns - received

    def _observe_ingress_completion_locked(self, lane, elapsed):
        metrics = self._metrics[lane]
        if elapsed is None:
            metrics["ingress_to_handler_completion_clock_unavailable"] += 1
            return
        self._ingress_completion_samples_ns[lane].append(elapsed)
        metrics["ingress_to_handler_completion_count"] += 1
        metrics["ingress_to_handler_completion_over_500ms"] += int(elapsed > 500_000_000)
        metrics["ingress_to_handler_completion_max_ns"] = max(
            metrics["ingress_to_handler_completion_max_ns"], elapsed)

    def _run_partition(self, lane: str, partition: int, queue: Queue | _KeyedLaneQueue, stop: Event) -> None:
        while (not stop.is_set() or not queue.empty()
               or (self._continuation_limits is not None and queue.has_active_claims())):
            try:
                if self._keyed_dispatch:
                    work = queue.get(timeout=None, stop=stop,
                                     drain_active=self._continuation_limits is not None)
                else:
                    work = queue.get(timeout=0.05)
            except Empty:
                continue
            resuming = isinstance(work, _Resumption)
            event = work.event if resuming else work
            started_ns = work.started_ns if resuming else monotonic_ns()
            handed_off = False
            owns_handler = resuming
            completed_accepted: Any = None
            has_completed = False
            try:
                if resuming:
                    with self._lock:
                        metrics = self._metrics[lane]
                        metrics["deferred_in_flight"] -= 1
                        metrics["deferred_resumed"] += 1
                        metrics["deferred_wait_max_ns"] = max(
                            metrics["deferred_wait_max_ns"], monotonic_ns() - started_ns)
                        fence = self._event_fence_locked(event)
                        if fence:
                            metrics["deferred_fenced"] += 1
                    # The receipt is terminal. Reconcile fsync even when the
                    # lane or provider epoch was retired; only publish if valid.
                    accepted = work.admission.resume(fence[1] if fence else None)
                    if fence:
                        # Count a successful, fenced completion as local loss;
                        # if resume raised, the handler error counts it instead.
                        with self._lock:
                            self._metrics[lane][fence[0]] += 1
                        accepted = False
                else:
                    lag_ns = max(0, started_ns - event.enqueued_at_ns)
                    with self._lock:
                        fence = self._event_fence_locked(event)
                        if fence:
                            self._metrics[lane][fence[0]] += 1
                            continue
                        metrics = self._metrics[lane]
                        metrics["handler_attempts"] += 1
                        metrics["in_flight"] += 1
                        self._inflight_started_ns[lane][id(event)] = started_ns
                        metrics["last_queue_lag_ns"] = lag_ns
                        metrics["max_queue_lag_ns"] = max(metrics["max_queue_lag_ns"], lag_ns)
                        self._queue_wait_samples_ns[lane].append(lag_ns)
                        owns_handler = True
                    accepted = _invoke_admission_handler(self._handler, event,
                                                         lane=lane, enqueued_ns=event.enqueued_at_ns)
                    if isinstance(accepted, DeferredAdmission):
                        if self._continuation_limits is None:
                            raise RuntimeError("handler returned a continuation without configured ownership")
                        with self._lock:
                            metrics = self._metrics[lane]
                            metrics["deferred_admissions"] += 1
                            metrics["deferred_in_flight"] += 1
                            metrics["deferred_highwater"] = max(
                                metrics["deferred_highwater"], metrics["deferred_in_flight"])
                        # The key and in-flight accounting are transferred,
                        # not released; completion may already be runnable.
                        try:
                            queue.defer(event, accepted, started_ns)
                        except Exception:
                            with self._lock:
                                self._metrics[lane]["deferred_in_flight"] -= 1
                            raise
                        handed_off = True
                        continue
                completed_accepted = accepted
                has_completed = True
                if accepted is not False:
                    self._dispatch_sequence_callbacks(event, lane)
            except BaseException as exc:
                with self._lock:
                    self._metrics[lane]["handler_errors"] += 1
                    self._handler_failed.add(lane)
                    self._last_error[lane] = (
                        f"{type(exc).__name__}: {exc}; lane fenced pending recovery"
                    )[:240]
                if not isinstance(exc, Exception):
                    return
            finally:
                if not handed_off:
                    if owns_handler:
                        completed_ns = monotonic_ns()
                        service_ns = max(0, completed_ns - started_ns)
                        cta_ns = max(0, completed_ns - event.enqueued_at_ns)
                        with self._lock:
                            metrics = self._metrics[lane]
                            metrics["in_flight"] -= 1
                            self._inflight_started_ns[lane].pop(id(event), None)
                            self._worker_service_samples_ns[lane].append(service_ns)
                            self._callback_to_admission_samples_ns[lane].append(cta_ns)
                            metrics["worker_service_completed"] += 1
                            metrics["worker_service_last_ns"] = service_ns
                            metrics["worker_service_total_ns"] += service_ns
                            metrics["worker_service_max_ns"] = max(metrics["worker_service_max_ns"], service_ns)
                            if has_completed:
                                metrics["processed"] += 1
                                if completed_accepted is False:
                                    metrics["handler_declined"] += 1
                                else:
                                    self._observe_ingress_completion_locked(
                                        lane, self._ingress_completion_ns(event, completed_ns))
                    if self._keyed_dispatch:
                        queue.task_done(event, stop=stop)
                    else:
                        queue.task_done()

    def _mark_batch_error(self, lane: str, exc: BaseException, count: int = 1) -> None:
        with self._lock:
            self._metrics[lane]["handler_errors"] += count
            self._handler_failed.add(lane)
            self._last_error[lane] = f"{type(exc).__name__}: {exc}; lane fenced pending recovery"[:240]

    def _run_microbatch_partition(self, lane: str, partition: int, queue: _KeyedLaneQueue, stop: Event) -> None:
        """Retain one key across an entire receipt and every ordered callback."""
        while not stop.is_set() or not queue.empty() or queue.has_active_claims():
            try:
                work = queue.get(timeout=None, stop=stop, drain_active=True)
            except Empty:
                continue
            resuming = isinstance(work, _BatchResumption)
            events = work.events if resuming else work
            count = len(events)
            started_ns = work.started_ns if resuming else monotonic_ns()
            handed_off = False
            owns_handler = resuming
            fatal = False
            completed_count = declined_count = 0
            completed_ingress = []
            receipt = work.admission if resuming else None
            try:
                if resuming:
                    with self._lock:
                        metrics = self._metrics[lane]
                        metrics["deferred_in_flight"] -= count
                        metrics["deferred_resumed"] += count
                        metrics["deferred_wait_max_ns"] = max(
                            metrics["deferred_wait_max_ns"], monotonic_ns() - started_ns)
                else:
                    with self._lock:
                        fence = self._event_fence_locked(events[0])
                        metrics = self._metrics[lane]
                        if fence:
                            metrics[fence[0]] += count
                            continue
                        metrics["handler_attempts"] += count
                        metrics["in_flight"] += count
                        metrics["microbatch_claims"] += 1
                        metrics["microbatch_events"] += count
                        metrics["microbatch_multi_claims"] += int(count > 1)
                        metrics["microbatch_max_size"] = max(metrics["microbatch_max_size"], count)
                        for event in events:
                            self._inflight_started_ns[lane][id(event)] = started_ns
                            lag_ns = max(0, started_ns - event.enqueued_at_ns)
                            metrics["last_queue_lag_ns"] = lag_ns
                            metrics["max_queue_lag_ns"] = max(metrics["max_queue_lag_ns"], lag_ns)
                        owns_handler = True
                    try:
                        single = self._backlog_batch_only and count == 1
                        if single:
                            # Fresh work still goes through the original
                            # single-event handler in both legacy modes.
                            result = _invoke_admission_handler(self._handler, events[0],
                                                               lane=lane, enqueued_ns=events[0].enqueued_at_ns)
                            if isinstance(result, DeferredAdmission):
                                if self._synchronous_batch_admission:
                                    raise RuntimeError("synchronous single handler returned a continuation")
                                admission = result
                                result = DeferredBatchAdmission(
                                    admission.ticket, (True,),
                                    lambda _index, fence_reason, admission=admission: admission.resume(fence_reason))
                            else:
                                result = (result is not False,)
                        else:
                            result = _invoke_admission_handler(self._batch_handler, events,
                                                               lane=lane, enqueued_ns=events[0].enqueued_at_ns)
                        if isinstance(result, DeferredBatchAdmission):
                            if (not isinstance(result.ticket, AdmissionTicket) or len(result.admitted) != count
                                    or not any(result.admitted)):
                                raise RuntimeError("invalid deferred microbatch receipt")
                            if self._synchronous_batch_admission:
                                # Keep the original synchronous worker/key
                                # ownership across fsync. Only already queued
                                # same-key events share a receipt; no collection
                                # delay, continuation slot or speculative state.
                                receipt = result
                                try:
                                    receipt.ticket.result()
                                except Exception:
                                    # Terminal failure is reconciled by every
                                    # admitted position below, not silently dropped.
                                    pass
                            else:
                                with self._lock:
                                    metrics = self._metrics[lane]
                                    metrics["deferred_admissions"] += count
                                    metrics["deferred_in_flight"] += count
                                    metrics["deferred_highwater"] = max(
                                        metrics["deferred_highwater"], metrics["deferred_in_flight"])
                                try:
                                    queue.defer_batch(events, result, started_ns)
                                except BaseException:
                                    with self._lock:
                                        self._metrics[lane]["deferred_in_flight"] -= count
                                    raise
                                handed_off = True
                                continue
                        elif (not isinstance(result, tuple) or len(result) != count
                              or (not single and any(value is not False for value in result))):
                            raise RuntimeError("microbatch must return a durable receipt or preflight declines")
                    except BaseException as exc:
                        self._mark_batch_error(lane, exc, count)
                        if not isinstance(exc, Exception):
                            return
                        continue

                # Reconcile each durable record, even when an earlier handler
                # fails or reconnect/recovery fences the lane mid-batch.
                for index, event in enumerate(events):
                    try:
                        if receipt is not None:
                            with self._lock:
                                fence = self._event_fence_locked(event)
                                if resuming and fence and receipt.admitted[index]:
                                    self._metrics[lane]["deferred_fenced"] += 1
                            accepted = receipt.resume_one(index, fence[1] if fence else None)
                            if fence and receipt.admitted[index]:
                                with self._lock:
                                    self._metrics[lane][fence[0]] += 1
                                accepted = False
                        else:
                            accepted = result[index]  # no durable submission
                        completed_count += 1
                        if accepted is False:
                            declined_count += 1
                        else:
                            self._dispatch_sequence_callbacks(event, lane)
                            completed_ingress.append(self._ingress_completion_ns(event, monotonic_ns()))
                    except BaseException as exc:
                        self._mark_batch_error(lane, exc)
                        if not isinstance(exc, Exception):
                            fatal = True
                if fatal:
                    return
            finally:
                if not handed_off:
                    if owns_handler:
                        completed_ns = monotonic_ns()
                        service_ns = max(0, completed_ns - started_ns)
                        cta_ns = max(0, completed_ns - events[-1].enqueued_at_ns)
                        lag_ns = max(0, started_ns - events[0].enqueued_at_ns)
                        with self._lock:
                            metrics = self._metrics[lane]
                            metrics["in_flight"] -= count
                            for event in events:
                                self._inflight_started_ns[lane].pop(id(event), None)
                            self._queue_wait_samples_ns[lane].append(lag_ns)
                            self._worker_service_samples_ns[lane].append(service_ns)
                            self._callback_to_admission_samples_ns[lane].append(cta_ns)
                            metrics["worker_service_completed"] += count
                            metrics["worker_service_last_ns"] = service_ns
                            metrics["worker_service_total_ns"] += service_ns * count
                            metrics["worker_service_max_ns"] = max(metrics["worker_service_max_ns"], service_ns)
                            metrics["processed"] += completed_count
                            metrics["handler_declined"] += declined_count
                            for elapsed in completed_ingress:
                                self._observe_ingress_completion_locked(lane, elapsed)
                    queue.task_done(events, stop=stop)

    def stop(self, *, timeout: float = 5.0, drain: bool = True) -> bool:
        with self._lifecycle_lock:
            return self._stop_serialized(timeout=timeout, drain=drain)

    def _stop_serialized(self, *, timeout: float, drain: bool) -> bool:
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        with self._lock:
            if not self._running and not self._workers:
                return True
            self._running = False
            workers = tuple(self._workers)
        if not drain:
            self._stop_all_lanes()
            with self._lock:
                for lane in LANES:
                    self._discard_lane_locked(lane, "shutdown_discarded")
        else:
            deadline = monotonic_ns() + int(timeout * 1_000_000_000)
            while any(not queue.empty() for lane_queues in self._queues.values() for queue in lane_queues):
                if monotonic_ns() >= deadline:
                    self._stop_all_lanes()
                    break
                # Workers are independent; this short sleep is only a shutdown drain wait.
                Event().wait(0.005)
            self._stop_all_lanes()
        deadline = monotonic_ns() + int(timeout * 1_000_000_000)
        for worker in workers:
            worker.join(timeout=max(0.0, (deadline - monotonic_ns()) / 1_000_000_000))
        workers_stopped = not any(worker.is_alive() for worker in workers)
        if workers_stopped:
            # An unexpectedly exited partition may leave queued events behind.
            # Once every worker is gone, account for and discard that unresolved
            # backlog explicitly rather than reporting a false clean drain.
            with self._lock:
                for lane in LANES:
                    self._discard_lane_locked(lane, "shutdown_discarded")
                    if self._keyed_dispatch and not self._metrics[lane]["in_flight"]:
                        self._metrics[lane]["orphaned_claims_discarded"] += self._queues[lane][0].retire_orphaned_claims()
        with self._lock:
            self._workers = [worker for worker in workers if worker.is_alive()]
            queues_empty = not any(
                not queue.empty()
                for lane_queues in self._queues.values()
                for queue in lane_queues
            )
            in_flight = sum(self._metrics[lane]["in_flight"] for lane in LANES)
            drained = workers_stopped and queues_empty and in_flight == 0
            if drained:
                self._overflowed.clear()
                self._handler_failed.clear()
                self._recovering.clear()
                self._epochs.clear()
        return drained

    def _signal_lane_stop(self, lane: str) -> None:
        self._lane_stops[lane].set()
        if self._keyed_dispatch:
            self._queues[lane][0].wake_for_retirement()

    def _stop_all_lanes(self) -> None:
        for lane in LANES:
            self._signal_lane_stop(lane)

    def _local_loss_locked(self, lane: str) -> int:
        # overflow_events diagnoses the same capacity refusals already
        # counted in overflow_rejected. Counting both overstates lost ticks.
        return sum(self._metrics[lane][key] for key in (
            "overflow_rejected", "overflow_discarded",
            "handler_errors", "handler_failure_rejected", "handler_failure_discarded",
            "recovery_discarded", "recovery_rejected", "shutdown_discarded",
            "orphaned_claims_discarded",
        ))

    def try_export_lane_statuses(self) -> dict[str, Any] | None:
        """Capture only three bounded lane summaries, never the full tracker."""
        if not self._lock.acquire(blocking=False):
            return None
        try:
            now = monotonic_ns()
            return {
                lane: {
                    "status": self._lane_status_locked(lane, now),
                    "generation": self._lane_generation[lane],
                    "local_loss_events": self._local_loss_locked(lane),
                }
                for lane in LANES
            }
        finally:
            self._lock.release()

    def snapshot(self) -> dict[str, Any]:
        now_ns = monotonic_ns()
        with self._lock:
            result = {}
            latency_samples = {}
            workers_by_lane = dict.fromkeys(LANES, 0)
            for worker in self._workers:
                if worker.is_alive():
                    for lane in LANES:
                        if f"-{lane}-" in worker.name:
                            workers_by_lane[lane] += 1
                            break
            for lane in LANES:
                metrics = dict(self._metrics[lane])
                # Capture queue depth and diagnostics in one condition lock
                # for keyed dispatch rather than sampling the same queue twice.
                keyed = self._queues[lane][0].diagnostics(now_ns) if self._keyed_dispatch else None
                depths = None if keyed is not None else [queue.qsize() for queue in self._queues[lane]]
                depth = keyed["queue_depth"] if keyed is not None else sum(depths)
                live_workers = workers_by_lane[lane]
                oldest_inflight = self._oldest_inflight_locked(lane, now_ns)
                status = self._lane_status_locked(lane, now_ns, live_workers=live_workers,
                                                  oldest_inflight=oldest_inflight)
                # Not interchangeable with provider-sequence integrity. These
                # are known local admission/delivery losses or failed handlers;
                # a recovered worker cannot reconstruct the missing history.
                local_loss = self._local_loss_locked(lane)
                metrics.update({
                    "status": status,
                    "lane_generation": self._lane_generation[lane],
                    "local_delivery_loss_events": local_loss,
                    "local_delivery_continuity": (
                        "LOCAL_LOSS_UNRECOVERED" if local_loss else "NO_RECORDED_LOCAL_LOSS"
                    ),
                    "last_recovery": dict(self._last_recovery[lane]) if self._last_recovery[lane] else None,
                    "queue_depth": depth,
                    "queue_capacity": self._lane_capacity[lane],
                    "nominal_queue_capacity": self._capacity_per_lane,
                    "queue_reserve_capacity": self._lane_capacity[lane] - self._capacity_per_lane,
                    "queue_reserve_depth": max(0, depth - self._capacity_per_lane),
                    "queue_reserve_high_watermark": max(0, metrics["queue_high_watermark"] - self._capacity_per_lane),
                    "partition_queue_depths": keyed["partition_queue_depths"] if keyed is not None else depths,
                    "capacity_policy": "SHARED_LANE_BUDGET",
                    "dispatch_policy": "KEYED_READY_FIFO" if self._keyed_dispatch else "FIXED_HASH_FIFO",
                    "partitions": self._partition_counts[lane],
                    "workers": live_workers,
                    "oldest_queued_age_ns": 0,
                    "oldest_in_flight_age_ns": oldest_inflight,
                    "handler_stall_threshold_ns": self._handler_stall_ns,
                    "last_error": self._last_error[lane],
                    "last_out_of_order_sequence": dict(self._last_out_of_order_sequence[lane]) if self._last_out_of_order_sequence[lane] else None,
                    "out_of_order_exchange_time_counts": dict(self._out_of_order_exchange_time_counts[lane]),
                    "service_time_semantics": "CLAIM_TO_COMPLETION_INCLUDING_DURABLE_WAIT",
                    "ingress_completion_semantics": "LOCAL_RECEIPT_TO_SUCCESSFUL_HANDLER_COMPLETION_NOT_SCANNER_CONSUMPTION",
                })
                if keyed is not None:
                    metrics.update(keyed)
                elif depth:
                    ages = []
                    for queue in self._queues[lane]:
                        with queue.mutex:
                            # FIFO order makes the head the oldest queued item.
                            # Avoid a full queue scan under the ingress lock.
                            if queue.queue:
                                ages.append(max(0, now_ns - queue.queue[0].enqueued_at_ns))
                    metrics["oldest_queued_age_ns"] = max(ages, default=0)
                latency_samples[lane] = (
                    tuple(self._callback_to_admission_samples_ns[lane]),
                    tuple(self._queue_wait_samples_ns[lane]),
                    tuple(self._worker_service_samples_ns[lane]),
                    tuple(self._ingress_completion_samples_ns[lane]),
                )
                result[lane] = metrics
            # Provider status dictionaries are internally replace-only. Capture
            # shallow mappings at the same logical point, copy nested values
            # after releasing the ingress lock.
            tracker = self._sequence_tracker._capture_snapshot()
            snapshot = {
                "enabled": self._running,
                "capacity_per_lane": self._capacity_per_lane,
                "hard_capacity_by_lane": dict(self._lane_capacity),
                "partitions_per_lane": self._partitions_per_lane,
                "partition_counts": dict(self._partition_counts),
                "dispatch_policy": "KEYED_READY_FIFO" if self._keyed_dispatch else "FIXED_HASH_FIFO",
                "worker_wait_policy": "EVENT_DRIVEN_KEYED" if self._keyed_dispatch else "TIMED_FIXED_FIFO",
                "continuation_limits": dict(self._continuation_limits) if self._continuation_limits is not None else None,
                "microbatch_limits": dict(self._microbatch_limits) if self._microbatch_limits is not None else None,
                "synchronous_batch_admission": self._synchronous_batch_admission,
                "backlog_batch_only": self._backlog_batch_only,
                "total_worker_count": sum(workers_by_lane.values()),
                "lanes": result,
            }
        # Compute bounded latency percentiles outside the ingress lock.
        for lane, (cta, queue, service, ingress) in latency_samples.items():
            queue_p99 = _percentile_ms(queue, 99.0)
            result[lane].update({
                "callback_to_admission_p50_ms": _percentile_ms(cta, 50.0),
                "callback_to_admission_p95_ms": _percentile_ms(cta, 95.0),
                "callback_to_admission_p99_ms": _percentile_ms(cta, 99.0),
                "queue_wait_p99_ms": queue_p99,
                "worker_dispatch_p99_ms": queue_p99,
                "worker_service_p99_ms": _percentile_ms(service, 99.0),
                "ingress_to_handler_completion_p99_ms": _percentile_ms(ingress, 99.0) if ingress else None,
            })
        snapshot["provider_sequence_integrity"] = {
            **self._sequence_tracker._detach_snapshot(tracker),
            "scope": "PROVIDER_INGRESS_NOT_DURABLE_DELIVERY",
        }
        return snapshot


__all__ = ["MarketDataEvent", "SharedIndexEventTransport", "TransportAdmission", "LANE_RECOVERY_STATUSES"]

