"""Bounded latest-tick state and freshness metrics for shared index feed."""
from __future__ import annotations

from threading import Condition, RLock
from time import monotonic_ns, time_ns
from typing import Any, Callable
from collections import deque
from bisect import bisect_left, bisect_right
from itertools import islice
from operator import attrgetter, itemgetter
from uuid import uuid4

from .shared_admission_roster import AdmissionRosterStamp

_HISTORY_TIMESTAMP = itemgetter(0)
_SOURCE_QUOTE_FIELDS = ("ltp", "bid", "ask", "bid_qty", "ask_qty", "oi", "volume",
                        "open", "high", "low", "close")
_SOURCE_QUOTE = attrgetter(*_SOURCE_QUOTE_FIELDS)

from .shared_index_admission_continuation import (
    AdmissionTicket, DeferredAdmission, DeferredBatchAdmission,
    MAX_FUTURES_MICROBATCH_SIZE, MAX_OTHER_MICROBATCH_SIZE,
    MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE, OPTIONS_CATCHUP_BATCH,
)
from .shared_index_spool_recorder import SpoolBackpressureError
from .shared_cache import put_market_data_record, get_shared_market_data_cache
from .contracts import InstrumentType, MarketDataRecord


class SharedIndexMarketDataState:
    MAX_INSTRUMENTS = 128  # 124 options (31 CE/PE strikes per index) + 2 spot + 2 index futures
    MAX_OI_HISTORY = 128
    MAX_VOLUME_HISTORY = 128
    MAX_TICK_HISTORY = 512
    VPTX_ARRIVAL_CAPACITY = 512
    OPTION_ARRIVAL_CAPACITY = 16384



    def __init__(self, *, max_age_seconds: float = 5.0, publish: Callable[[Any], None] | None = None, observe: Callable[[Any], None] | None = None, admit: Callable[[Any], bool | tuple[bool, int | None]] | None = None, submit_admission: Callable[[Any], AdmissionTicket] | None = None, submit_batch_admission: Callable[[tuple[Any, ...]], AdmissionTicket] | None = None, submit_sync_batch_admission: Callable[[tuple[Any, ...]], AdmissionTicket] | None = None, capture_admission_roster: bool = False, publish_shared_cache: bool = True):
        if max_age_seconds <= 0:
            raise ValueError("max_age_seconds must be positive")
        self.max_age_ns = int(max_age_seconds * 1_000_000_000)
        self._publish_shared_cache = publish_shared_cache
        self._lock = RLock()
        self._latest: dict[str, Any] = {}
        # Secondary indexes avoid rebuilding the full enriched snapshot for IV.
        self._latest_by_token: dict[str, dict[str, Any]] = {}
        self._latest_by_underlying_type: dict[tuple[str, str], dict[str, Any]] = {}
        # Once the runner publishes its owned universe, late ticks for retired
        # contracts are rejected instead of repopulating the cache after rotation.
        self._allowed_keys: set[str] | None = None
        if type(capture_admission_roster) is not bool or (capture_admission_roster and admit is None):
            raise ValueError("roster capture requires explicit durable admission")
        self._capture_admission_roster = capture_admission_roster
        self._roster_epoch = uuid4().hex if capture_admission_roster else None
        self._roster_revision = 0
        self._roster_stamp = None
        self._retired_dropped = 0
        self._publish = publish or (lambda _record: None)
        self._observe = observe
        if submit_admission is not None and admit is None:
            raise ValueError("continuation admission requires synchronous compatibility admission")
        if submit_batch_admission is not None and submit_admission is None:
            raise ValueError("microbatch admission requires continuation admission")
        if submit_sync_batch_admission is not None and (
                admit is None or submit_admission is not None or submit_batch_admission is not None):
            raise ValueError("synchronous batch admission requires exclusive synchronous compatibility admission")
        self._admit = admit
        self._submit_admission = submit_admission
        self._submit_batch_admission = submit_batch_admission if submit_sync_batch_admission is None else submit_sync_batch_admission
        self._admission_errors = 0
        self._transient_backpressure_errors = 0
        self._admission_failed = False
        self._admission_rejected = 0
        # Durable journal admission and live-state publication are distinct
        # milestones. A concurrent universe rotation or state update can make
        # a successfully journaled observation ineligible for live publication.
        self._durable_admitted = 0
        # Exact journal cursors are keyed by the admitted record instance until
        # the runner consumes them immediately after on_record(). Source-time
        # identity alone is insufficient when distinct ticks share a timestamp.
        self._admission_sequences: dict[int, tuple[Any, int]] = {}
        self._journaled_not_live_published = 0
        self._journaled_not_live_published_by_reason = {
            "retired_instrument": 0,
            "instrument_capacity": 0,
            "duplicate_timestamp": 0,
            "duplicate_history_timestamp": 0,
        }
        self._observe_errors = 0
        # Accepted-event tickets preserve observer order while callbacks run
        # outside the state lock; slow journal I/O cannot block state readers.
        self._observe_condition = Condition()
        self._observe_issued = 0
        self._observe_next = 0
        self._accepted = 0
        self._stale_dropped = 0
        self._invalid_timestamp_dropped = 0
        self._out_of_order = 0
        self._delayed_processed = 0
        self._capacity_dropped = 0
        self._publish_errors = 0
        self._cache_publish_errors = 0
        # Stage-level callback timings identify cold-start/cache contention without
        # changing the state-lock publication ordering.
        self._callback_timing = {
            "cache_publish_count": 0, "cache_publish_total_ns": 0,
            "cache_publish_max_ns": 0, "consumer_publish_count": 0,
            "consumer_publish_total_ns": 0, "consumer_publish_max_ns": 0,
        }
        self._oi_history: dict[str, deque[tuple[int, int]]] = {}
        self._volume_history: dict[str, deque[tuple[int, int]]] = {}
        self._tick_history: dict[str, deque[tuple[int, float | None, float | None, float | None, float | None, float | None]]] = {}
        self._observation_history: dict[str, deque[Any]] = {}
        self._option_observation_counts: dict[str, int] = {}
        self._option_arrival_generation: int = 1
        self._option_arrival_seq: dict[str, int] = {}
        self._option_arrivals: dict[str, deque[tuple[int, Any]]] = {}
        # Four active spot/futures lanes only. References are appended once
        # at the existing accepted-state boundary, never serialized or
        # delivered to a consumer under the feed lock.
        self._vptx_arrivals: dict[str, deque[tuple[int, Any]]] = {}




    def _record_journaled_not_live_published(self, reason: str, *, durable_admitted: bool) -> None:
        """Count a durable event rejected by the second live-state validation.

        Caller holds _lock. Durable journal admission is an independent
        milestone; accepted_ticks counts only observations committed to the
        in-memory live state.
        """
        if not durable_admitted:
            return
        self._journaled_not_live_published += 1
        self._journaled_not_live_published_by_reason[reason] = (
            self._journaled_not_live_published_by_reason.get(reason, 0) + 1
        )

    @staticmethod
    def _contains_timestamp(history, stamp: int) -> bool:
        if not history or stamp < history[0][0] or stamp > history[-1][0]:
            return False
        index = bisect_left(history, stamp, key=_HISTORY_TIMESTAMP)
        return index < len(history) and history[index][0] == stamp

    @staticmethod
    def _history_for(histories, key, limit):
        history = histories.get(key)
        if history is None:
            history = histories[key] = deque(maxlen=limit)
        return history

    @staticmethod
    def _insert_bounded_history(history, item, stamp: int, timestamp, *, replace_equal: bool = False, retain_equal: bool = False) -> bool:
        """Insert in source-time order without rebuilding a full bounded deque."""
        if not history:
            history.append(item)
            return True
        last_stamp = timestamp(history[-1])
        if stamp > last_stamp:
            history.append(item)
            return True
        # Metric histories contain exactly one bucket per source timestamp;
        # common coarse-time updates can replace the tail in O(1). Raw tick
        # observations use retain_equal instead, preserving every identity.
        if stamp == last_stamp and replace_equal and not retain_equal:
            history[-1] = item
            return True
        index = bisect_left(history, stamp, key=timestamp)
        if index < len(history) and timestamp(history[index]) == stamp:
            if retain_equal:
                index = bisect_right(history, stamp, key=timestamp)
            elif replace_equal:
                history[index] = item
                return True
            else:
                return False
        if len(history) == history.maxlen:
            # The old implementation retained only the newest maxlen rows.
            # An older arrival is still accepted durably but not retained.
            if index == 0:
                return True
            history.popleft()
            index -= 1
        history.insert(index, item)
        return True

    @staticmethod
    def _same_source_observation(first: Any, second: Any) -> bool:
        """Prefer the provider identity; do not collapse changed market fields.

        Index frames have no usable provider sequence. For those, the same
        timestamp plus identical canonical quote fields is the conservative
        duplicate rule. Arrival-clock differences alone do not prove a new tick.
        """
        if type(first) is MarketDataRecord and type(second) is MarketDataRecord:
            if (first.provider_sequence_number is not None and second.provider_sequence_number is not None
                    and first.provider_session_id and second.provider_session_id):
                return (first.provider_session_id, first.provider_sequence_number) == (
                    second.provider_session_id, second.provider_sequence_number
                )
            return _SOURCE_QUOTE(first) == _SOURCE_QUOTE(second) and first.payload == second.payload
        first_seq = getattr(first, "provider_sequence_number", None)
        second_seq = getattr(second, "provider_sequence_number", None)
        first_session = getattr(first, "provider_session_id", None)
        second_session = getattr(second, "provider_session_id", None)
        if first_seq is not None and second_seq is not None and first_session and second_session:
            return (first_session, first_seq) == (second_session, second_seq)
        return (
            all(getattr(first, field, None) == getattr(second, field, None) for field in _SOURCE_QUOTE_FIELDS)
            and getattr(first, "payload", None) == getattr(second, "payload", None)
        )

    def _same_timestamp_duplicate_locked(self, key: str, previous: Any, record: Any, histories=None) -> bool:
        if self._same_source_observation(previous, record):
            return True
        previous_seq = getattr(previous, "provider_sequence_number", None)
        sequence = getattr(record, "provider_sequence_number", None)
        session = getattr(record, "provider_session_id", None)
        if sequence is None or not session:
            # A -> B -> A at one coarse exchange timestamp can be real price
            # movement, not a replay. Only the consecutive identical quote is
            # provably redundant without a provider event identity.
            return False
        if session == getattr(previous, "provider_session_id", None) and previous_seq is not None and sequence > previous_seq:
            return False  # hot path: advancing provider sequence
        return self._duplicate_at_source_time_locked(key, record, record.timestamp_ns, histories)

    def _duplicate_at_source_time_locked(self, key: str, record: Any, stamp: int, histories=None) -> bool:
        history, ticks, oi, volume = histories if histories is not None else (
            self._observation_history.get(key, ()), self._tick_history.get(key, ()),
            self._oi_history.get(key, ()), self._volume_history.get(key, ()),
        )
        if not history or stamp < history[0].timestamp_ns or stamp > history[-1].timestamp_ns:
            return False
        index = bisect_left(history, stamp, key=lambda item: item.timestamp_ns)
        if index < len(history) and history[index].timestamp_ns == stamp:
            while index < len(history) and history[index].timestamp_ns == stamp:
                if self._same_source_observation(history[index], record):
                    return True
                index += 1
            return False
        # A metric bucket inside the retained raw-history range without its
        # canonical observation indicates inconsistent state, not a proven
        # distinct tick. Preserve the existing atomic rejection invariant.
        return (
            self._contains_timestamp(ticks, stamp)
            or (record.oi is not None and any(row[0] == stamp for row in oi))
            or (record.volume is not None and any(row[0] == stamp for row in volume))
        )

    def _preflight_locked(self, record: Any, key: str, ts: int, previous: Any, histories=None) -> bool:
        # Called with the mutation lock, with either the real state or a
        # private one-key shadow. Never reject solely because data is old.
        if ts > time_ns() + 1_000_000_000:
            self._stale_dropped += 1
            return False
        if self._allowed_keys is not None and key not in self._allowed_keys:
            self._retired_dropped += 1
            return False
        if previous is not None and ts == previous.timestamp_ns and (
            self._same_timestamp_duplicate_locked(key, previous, record, histories)
        ):
            self._out_of_order += 1
            return False
        if previous is None and len(self._latest) >= self.MAX_INSTRUMENTS:
            self._capacity_dropped += 1
            return False
        if previous is not None and ts < previous.timestamp_ns and (
            self._duplicate_at_source_time_locked(key, record, ts, histories)
        ):
            self._out_of_order += 1
            return False
        return True

    def _preflight_record(self, record: Any) -> bool:
        if type(record) is MarketDataRecord:
            key, ts = record.instrument.value, record.timestamp_ns
        else:
            key = getattr(getattr(record, "instrument", None), "value", "")
            ts = getattr(record, "timestamp_ns", None)
        if not key:
            return False
        if isinstance(ts, bool) or not isinstance(ts, int) or ts <= 0:
            with self._lock:
                self._invalid_timestamp_dropped += 1
            return False
        with self._lock:
            return self._preflight_locked(record, key, ts, self._latest.get(key))

    def _apply_source_history(self, record, delayed, histories) -> None:
        # The shadow and real state use exactly the same bounded source-time
        # history algorithm, including equal timestamps and metric buckets.
        observations, ticks, oi, volume = histories
        ts = record.timestamp_ns
        if record.oi is not None:
            self._insert_bounded_history(oi, (ts, record.oi), ts, _HISTORY_TIMESTAMP, replace_equal=not delayed)
        self._insert_bounded_history(ticks, (ts, record.ltp, record.bid, record.ask, record.bid_qty, record.ask_qty), ts, _HISTORY_TIMESTAMP, replace_equal=not delayed)
        if not delayed:
            observations.append(record)
        else:
            self._insert_bounded_history(observations, record, ts, lambda item: item.timestamp_ns, retain_equal=True)
        if record.volume is not None:
            self._insert_bounded_history(volume, (ts, record.volume), ts, _HISTORY_TIMESTAMP, replace_equal=not delayed)

    def _preflight_batch(self, records: tuple[Any, ...]) -> tuple[bool, ...]:
        if not isinstance(records, tuple) or not 1 <= len(records) <= MAX_FUTURES_MICROBATCH_SIZE:
            raise ValueError("instrument microbatch must contain 1..16 records")
        if len(records) > MAX_OTHER_MICROBATCH_SIZE:
            futures_only = all(record.instrument_type == InstrumentType.FUTURE for record in records)
            options_catchup = (OPTIONS_CATCHUP_BATCH.get()
                               and len(records) <= MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE
                               and all(record.instrument_type == InstrumentType.OPTION for record in records))
            if not (futures_only or options_catchup):
                raise ValueError(f"instrument microbatch must contain 1..{MAX_OTHER_MICROBATCH_SIZE} records")
        key = records[0].instrument.value
        if any(record.instrument.value != key for record in records):
            raise ValueError("instrument microbatch must contain exactly one key")
        with self._lock:
            previous = self._latest.get(key)
            if len(records) == 1:
                ts = records[0].timestamp_ns
                if isinstance(ts, bool) or not isinstance(ts, int) or ts <= 0:
                    self._invalid_timestamp_dropped += 1
                    return (False,)
                return (self._preflight_locked(records[0], key, ts, previous),)
            # Most groups (advancing time, or coarse source time with
            # advancing provider identity / sequence-less quote changes)
            # require only a private latest pointer. Clone bounded history
            # lazily *only* when the exact duplicate predicate needs it.
            histories = None
            prefix = []
            accepted = []
            for record in records:
                ts = record.timestamp_ns
                if isinstance(ts, bool) or not isinstance(ts, int) or ts <= 0:
                    self._invalid_timestamp_dropped += 1
                    accepted.append(False)
                    continue
                if histories is None and previous is not None:
                    sequence = record.provider_sequence_number
                    session = record.provider_session_id
                    needs_history = ts < previous.timestamp_ns or (
                        ts == previous.timestamp_ns and sequence is not None and session
                        and not (session == previous.provider_session_id
                                 and previous.provider_sequence_number is not None
                                 and sequence > previous.provider_sequence_number)
                    )
                    if needs_history:
                        histories = (
                            deque(self._observation_history.get(key, ()), maxlen=self.MAX_TICK_HISTORY),
                            deque(self._tick_history.get(key, ()), maxlen=self.MAX_TICK_HISTORY),
                            deque(self._oi_history.get(key, ()), maxlen=self.MAX_OI_HISTORY),
                            deque(self._volume_history.get(key, ()), maxlen=self.MAX_VOLUME_HISTORY),
                        )
                        # Before the first history lookup every accepted
                        # prefix entry was non-delayed. Apply them privately
                        # to reproduce precise bounded eviction/metric rules.
                        for item in prefix:
                            self._apply_source_history(item, False, histories)
                        prefix.clear()
                valid = self._preflight_locked(record, key, ts, previous, histories)
                accepted.append(valid)
                if valid:
                    delayed = previous is not None and ts < previous.timestamp_ns
                    if histories is not None:
                        self._apply_source_history(record, delayed, histories)
                    else:
                        prefix.append(record)
                    if not delayed:
                        previous = record
            return tuple(accepted)

    def _prepare_record_for_admission(self, record):
        if not self._capture_admission_roster:
            return record if self._preflight_record(record) else None
        with self._lock:
            if not self._preflight_record(record):
                return None
            if self._roster_stamp is None:
                raise RuntimeError("preflight roster evidence unavailable")
            return self._roster_stamp.tag(record)

    def _prepare_batch_for_admission(self, records):
        if not self._capture_admission_roster:
            admitted = self._preflight_batch(records)
            return admitted, tuple(record for record, valid in zip(records, admitted) if valid)
        with self._lock:
            admitted = self._preflight_batch(records)
            if not any(admitted):
                return admitted, ()
            if self._roster_stamp is None:
                raise RuntimeError("preflight roster evidence unavailable")
            return admitted, tuple(self._roster_stamp.tag(record)
                                   for record, valid in zip(records, admitted) if valid)

    def _admission_error(self, count: int = 1) -> bool:
        with self._lock:
            self._admission_errors += count
            self._admission_failed = True
        return False

    def _transient_backpressure_error(self, count: int = 1) -> bool:
        with self._lock:
            self._admission_errors += count
            self._transient_backpressure_errors += count
        return False

    def on_record(self, record: Any) -> bool:
        try:
            journal_record = self._prepare_record_for_admission(record)
            if journal_record is None:
                return False
            admission = self._admit(journal_record) if self._admit is not None else True
        except SpoolBackpressureError:
            return self._transient_backpressure_error()
        except Exception:
            return self._admission_error()
        return self._complete_record(record, admission)

    def begin_record(self, record: Any) -> bool | DeferredAdmission:
        """Preflight and submit; the transport owns the key until reconciliation."""
        if self._submit_admission is None:
            return self.on_record(record)
        try:
            journal_record = self._prepare_record_for_admission(record)
            if journal_record is None:
                return False
            ticket = self._submit_admission(journal_record)
            if not isinstance(ticket, AdmissionTicket):
                raise TypeError("invalid durable admission receipt")
        except SpoolBackpressureError:
            return self._transient_backpressure_error()
        except Exception:
            return self._admission_error()

        def resume(fence_reason: str | None) -> bool:
            try:
                admission = ticket.result(timeout=0)
            except SpoolBackpressureError:
                return self._transient_backpressure_error()
            except Exception:
                return self._admission_error()
            return self._complete_record(record, admission, fence_reason=fence_reason)

        return DeferredAdmission(ticket, resume)

    def begin_batch(self, records: tuple[Any, ...]) -> tuple[bool, ...] | DeferredBatchAdmission:
        """Plan privately, submit atomically, and apply each record only after ACK."""
        if self._submit_batch_admission is None:
            raise RuntimeError("microbatch admission is not configured")
        admitted, journal_records = self._prepare_batch_for_admission(records)
        if not any(admitted):
            return admitted
        try:
            ticket = self._submit_batch_admission(journal_records)
            if not isinstance(ticket, AdmissionTicket):
                raise TypeError("invalid durable batch receipt")
        except SpoolBackpressureError:
            self._transient_backpressure_error(sum(admitted))
            return (False,) * len(records)
        except Exception:
            self._admission_error(sum(admitted))
            return (False,) * len(records)
        next_index = 0

        def resume_one(index: int, fence_reason: str | None) -> bool:
            nonlocal next_index
            if index != next_index or index >= len(records):
                raise RuntimeError("microbatch must resume once in FIFO order")
            next_index += 1
            if not admitted[index]:
                return False
            try:
                admission = ticket.result(timeout=0)
            except SpoolBackpressureError:
                return self._transient_backpressure_error()
            except Exception:
                return self._admission_error()
            return self._complete_record(records[index], admission, fence_reason=fence_reason)

        return DeferredBatchAdmission(ticket, admitted, resume_one)

    def _complete_record(self, record: Any, admission, *, fence_reason: str | None = None) -> bool:
        # The durable ACK and live-state publication remain distinct milestones.
        key, ts = record.instrument.value, record.timestamp_ns
        durable_admitted = False
        journal_sequence = None
        if self._admit is not None:
            try:
                if isinstance(admission, tuple):
                    admitted, journal_sequence = admission
                else:
                    admitted = admission
                if not admitted:
                    with self._lock:
                        self._admission_rejected += 1
                    return False
                if journal_sequence is not None and (
                    isinstance(journal_sequence, bool)
                    or not isinstance(journal_sequence, int)
                    or journal_sequence < 1
                ):
                    raise ValueError("journal admission returned an invalid sequence")
                durable_admitted = True
            except SpoolBackpressureError:
                return self._transient_backpressure_error()
            except Exception:
                return self._admission_error()
        with self._lock:
            # The receipt is already durable; update its accounting under the
            # existing publication lock, including every fenced/rejected path.
            # No extra lock acquisition or ACK-before-fsync is introduced.
            if durable_admitted:
                self._durable_admitted += 1
            if fence_reason is not None:
                self._record_journaled_not_live_published(fence_reason, durable_admitted=durable_admitted)
                return False
            if self._allowed_keys is not None and key not in self._allowed_keys:
                self._retired_dropped += 1
                self._record_journaled_not_live_published(
                    "retired_instrument", durable_admitted=durable_admitted
                )
                return False
            previous = self._latest.get(key)
            if key not in self._latest and len(self._latest) >= self.MAX_INSTRUMENTS:
                self._capacity_dropped += 1
                self._record_journaled_not_live_published(
                    "instrument_capacity", durable_admitted=durable_admitted
                )
                return False
            # Keep every accepted observation in exchange-timestamp order.
            # A delayed frame is processed into bounded history, but it must
            # never replace the latest quote or be published as a newer tick.
            if previous is not None and ts == previous.timestamp_ns and (
                self._same_timestamp_duplicate_locked(key, previous, record)
            ):
                self._out_of_order += 1
                self._record_journaled_not_live_published(
                    "duplicate_timestamp", durable_admitted=durable_admitted
                )
                return False
            delayed = previous is not None and ts < previous.timestamp_ns
            # Only delayed frames can duplicate a retained timestamp: normal
            # frames advance beyond the latest timestamp and therefore beyond
            # every history entry. Preflight all streams before any mutation.
            duplicate = delayed and self._duplicate_at_source_time_locked(key, record, ts)
            if duplicate:
                self._out_of_order += 1
                self._record_journaled_not_live_published(
                    "duplicate_history_timestamp", durable_admitted=durable_admitted
                )
                return False
            self._apply_source_history(record, delayed, (
                self._history_for(self._observation_history, key, self.MAX_TICK_HISTORY),
                self._history_for(self._tick_history, key, self.MAX_TICK_HISTORY),
                self._history_for(self._oi_history, key, self.MAX_OI_HISTORY) if record.oi is not None else None,
                self._history_for(self._volume_history, key, self.MAX_VOLUME_HISTORY) if record.volume is not None else None,
            ))
            if getattr(record, "instrument_type", None) is InstrumentType.OPTION:
                self._option_observation_counts[key] = self._option_observation_counts.get(key, 0) + 1
            if not delayed:
                self._latest[key] = record
            if type(record) is MarketDataRecord:
                token = str(record.instrument.token or "")
                raw_underlying = str(record.underlying or "")
                kind = record.instrument_type.value
            else:
                token = str(getattr(getattr(record, "instrument", None), "token", "") or "") if not delayed else ""
                raw_underlying = str(getattr(record, "underlying", "") or "")
                raw_kind = getattr(record, "instrument_type", None)
                kind = getattr(raw_kind, "value", raw_kind)
            if not delayed:
                if token:
                    # Broker tokens are only unique within an exchange/segment.
                    # Preserve full identity so NSE/NFO collisions cannot cross-match.
                    self._latest_by_token.setdefault(token, {})[key] = record
                underlying = raw_underlying.strip().upper()
                normalized_kind = str(kind or "").lower()
                if underlying and normalized_kind == "index":
                    self._latest_by_underlying_type.setdefault((underlying, normalized_kind), {})[key] = record
            self._accepted += 1
            if kind == "option":
                option_underlying = raw_underlying.strip().upper()
                if option_underlying:
                    seq = self._option_arrival_seq.get(option_underlying, 0) + 1
                    self._option_arrival_seq[option_underlying] = seq
                    option_tape = self._option_arrivals.get(option_underlying)
                    if option_tape is None:
                        option_tape = self._option_arrivals[option_underlying] = deque(
                            maxlen=self.OPTION_ARRIVAL_CAPACITY
                        )
                    option_tape.append((seq, record))
            if kind in {"index", "future"} and raw_underlying.upper() in {"NIFTY", "BANKNIFTY"}:
                tape = self._vptx_arrivals.get(key)
                if tape is None:
                    tape = self._vptx_arrivals[key] = deque(maxlen=self.VPTX_ARRIVAL_CAPACITY)
                tape.append((tape[-1][0] + 1 if tape else 1, record))
            if self._admit is not None and journal_sequence is not None:
                self._admission_sequences[id(record)] = (record, journal_sequence)
            observation_ticket = None
            if self._observe is not None:
                observation_ticket = self._observe_issued
                self._observe_issued += 1
            if delayed:
                self._delayed_processed += 1
            # Keep cache publication ordered with universe retirement. Otherwise
            # retain_instruments() can delete a retired key while this accepted
            # tick is outside the lock, and the delayed cache write resurrects it.
            if not delayed:
                cache_started_ns = monotonic_ns()
                try:
                    if self._publish_shared_cache:
                        put_market_data_record(record)
                except Exception:
                    # Cache publication must not strand an issued observer ticket:
                    # the durable journal still needs this accepted observation.
                    self._cache_publish_errors += 1
                finally:
                    cache_elapsed_ns = max(0, monotonic_ns() - cache_started_ns)
                    self._callback_timing["cache_publish_count"] += 1
                    self._callback_timing["cache_publish_total_ns"] += cache_elapsed_ns
                    self._callback_timing["cache_publish_max_ns"] = max(
                        self._callback_timing["cache_publish_max_ns"], cache_elapsed_ns
                    )
                publish_started_ns = monotonic_ns()
                try:
                    self._publish(record)
                except Exception:
                    # Consumer/UI publication must not break broker tick processing.
                    self._publish_errors += 1
                finally:
                    publish_elapsed_ns = max(0, monotonic_ns() - publish_started_ns)
                    self._callback_timing["consumer_publish_count"] += 1
                    self._callback_timing["consumer_publish_total_ns"] += publish_elapsed_ns
                    self._callback_timing["consumer_publish_max_ns"] = max(
                        self._callback_timing["consumer_publish_max_ns"], publish_elapsed_ns
                    )
        # Dispatch accepted observations in acceptance order, but never hold
        # the state lock while the observer performs potentially blocking I/O.
        # Later callbacks wait here (outside the state lock) for their ticket.
        if observation_ticket is None:
            return True
        with self._observe_condition:
            while observation_ticket != self._observe_next:
                self._observe_condition.wait()
            try:
                self._observe(record)
            except Exception:
                with self._lock:
                    self._observe_errors += 1
            finally:
                self._observe_next += 1
                self._observe_condition.notify_all()
        return True



    def take_admission_sequence(self, record: Any) -> int | None:
        """Consume the exact durable cursor associated with one accepted record."""
        with self._lock:
            item = self._admission_sequences.pop(id(record), None)
            return item[1] if item is not None and item[0] is record else None

    def clear(self) -> int:
        """Clear current cached records/history without resetting cumulative counters."""
        with self._lock:
            removed = len(self._latest)
            for key in tuple(self._latest):
                if self._publish_shared_cache:
                    get_shared_market_data_cache().delete(key)
            self._latest.clear()
            self._latest_by_token.clear()
            self._latest_by_underlying_type.clear()
            self._allowed_keys = None
            if self._capture_admission_roster:
                self._roster_epoch = uuid4().hex
                self._roster_revision = 0
                self._roster_stamp = None
            self._oi_history.clear()
            self._volume_history.clear()
            self._tick_history.clear()
            self._observation_history.clear()
            self._option_observation_counts.clear()
            self._option_arrival_generation += 1
            self._option_arrival_seq.clear()
            self._option_arrivals.clear()
            self._vptx_arrivals.clear()
            self._admission_sequences.clear()
            # A full runner stop/start is the recovery boundary for a prior
            # durable-admission fault. Keep cumulative error counters, but do
            # not let the old failure flag poison ordinary later rejections.
            self._admission_failed = False
            return removed


    def is_instrument_allowed(self, key) -> bool:
        """Return whether the active Shared Runner subscription owns this key."""
        value = str(getattr(key, "value", "") or "")
        with self._lock:
            return self._allowed_keys is not None and value in self._allowed_keys

    def retain_instruments(self, keys, *, descriptor_sha256: str | None = None) -> int:
        """Drop cached runner records for contracts no longer subscribed."""
        allowed = {key.value for key in keys}
        with self._lock:
            if self._capture_admission_roster and (allowed != self._allowed_keys
                    or self._roster_stamp is None
                    or self._roster_stamp.descriptor_sha256 != descriptor_sha256):
                revision = self._roster_revision + 1
                self._roster_stamp = AdmissionRosterStamp.for_keys(
                    self._roster_epoch, revision, allowed, descriptor_sha256=descriptor_sha256)
                self._roster_revision = revision
            self._allowed_keys = allowed
            removed = [key for key in self._latest if key not in allowed]
            for key in removed:
                retired = self._latest.pop(key, None)
                if retired is not None:
                    token = str(getattr(getattr(retired, "instrument", None), "token", "") or "")
                    if token:
                        token_records = self._latest_by_token.get(token)
                        if token_records is not None:
                            token_records.pop(key, None)
                            if not token_records:
                                self._latest_by_token.pop(token, None)
                    underlying = str(getattr(retired, "underlying", "") or "").strip().upper()
                    kind = str(getattr(getattr(retired, "instrument_type", None), "value", "") or "").lower()
                    if underlying and kind:
                        indexed_records = self._latest_by_underlying_type.get((underlying, kind))
                        if indexed_records is not None:
                            indexed_records.pop(key, None)
                            if not indexed_records:
                                self._latest_by_underlying_type.pop((underlying, kind), None)
                # Retired contracts must not leave replayable quotes in the shared cache.
                if self._publish_shared_cache:
                    get_shared_market_data_cache().delete(key)
                self._oi_history.pop(key, None)
                self._volume_history.pop(key, None)
                self._tick_history.pop(key, None)
                self._observation_history.pop(key, None)
                self._option_observation_counts.pop(key, None)
                self._vptx_arrivals.pop(key, None)
            return len(removed)



    def try_export_latest(self, active_keys: tuple[str, ...]):
        """Capture immutable accepted record references without copying history.

        Only the snapshot exporter uses this. It must never wait behind a state
        mutation or include a record outside the captured subscription roster.
        """
        if not self._lock.acquire(blocking=False):
            return None
        try:
            return (
                tuple(self._latest[key] for key in active_keys if key in self._latest),
                self._admission_failed,
            )
        finally:
            self._lock.release()

    def latest_records_for_tokens(
        self, tokens, *, exchange: str | None = None, segment: str | None = None,
    ) -> tuple[dict[str, Any], ...]:
        """Return raw latest records by token, optionally constrained to venue identity.

        Broker tokens are not globally unique; callers resolving a specific
        instrument universe must pass its exchange and segment.
        """
        requested = tuple(dict.fromkeys(str(token) for token in tokens if str(token)))
        wanted_exchange = str(exchange or "").strip().upper()
        wanted_segment = str(segment or "").strip().upper()
        with self._lock:
            records = tuple(
                record
                for token in requested
                for record in self._latest_by_token.get(token, {}).values()
                if (not wanted_exchange or record.instrument.exchange.strip().upper() == wanted_exchange)
                and (not wanted_segment or record.instrument.segment.strip().upper() == wanted_segment)
            )
        return tuple(record.as_dict() for record in records)

    def latest_records_for_instruments(self, instrument_type: str, underlyings) -> tuple[dict[str, Any], ...]:
        """Return raw latest records for a small set of underlying/type pairs."""
        kind = str(instrument_type or "").strip().lower()
        symbols = tuple(dict.fromkeys(str(item).strip().upper() for item in underlyings if str(item).strip()))
        with self._lock:
            records = tuple(
                max(indexed_records.values(), key=lambda record: record.timestamp_ns)
                for symbol in symbols
                if (indexed_records := self._latest_by_underlying_type.get((symbol, kind)))
            )
        return tuple(record.as_dict() for record in records)

    def records_snapshot(self) -> list[dict[str, Any]]:
        """Return bounded current records with per-contract OI change over ~1s."""
        now = time_ns()
        with self._lock:
            latest = tuple(self._latest.items())
            oi_history = {key: tuple(history) for key, history in self._oi_history.items()}
            volume_history = {key: tuple(history) for key, history in self._volume_history.items()}
            tick_history = {key: tuple(history) for key, history in self._tick_history.items()}
        result = []
        for key, record in latest:
            data = record.as_dict()
            age_ns = now - record.timestamp_ns
            data["feed_age_seconds"] = max(0.0, age_ns / 1e9)
            data["fresh"] = -1_000_000_000 <= age_ns <= self.max_age_ns
            history = oi_history.get(key, ())
            vol_history = volume_history.get(key, ())
            ticks = tick_history.get(key, ())
            # Histories are immutable, source-time-ordered tuples captured
            # above. Binary search preserves inclusive cutoffs and the last
            # sample at equal timestamps without repeated Python scans.
            cutoffs = {window: record.timestamp_ns - window * 1_000_000_000
                       for window in (1, 3, 5)}
            for window, cutoff in cutoffs.items():
                index = bisect_right(history, cutoff, key=_HISTORY_TIMESTAMP) - 1
                baseline_oi = history[index][1] if index >= 0 else None
                data[f"oi_delta_{window}s"] = (
                    record.oi - baseline_oi
                    if record.oi is not None and baseline_oi is not None
                    and (window != 1 or len(history) >= 2) else None
                )
            for window, cutoff in cutoffs.items():
                index = bisect_right(vol_history, cutoff, key=_HISTORY_TIMESTAMP) - 1
                baseline_volume = vol_history[index][1] if index >= 0 else None
                data[f"volume_delta_{window}s"] = (
                    record.volume - baseline_volume
                    if record.volume is not None and baseline_volume is not None
                    and record.volume >= baseline_volume
                    and (window != 1 or len(vol_history) >= 2) else None
                )
            quote_indices = {window: bisect_right(ticks, cutoff, key=_HISTORY_TIMESTAMP) - 1
                             for window, cutoff in cutoffs.items()}
            for window, index in quote_indices.items():
                # Price baselines skip missing LTP; quote baselines do not.
                while index >= 0 and ticks[index][1] is None:
                    index -= 1
                baseline = ticks[index][1] if index >= 0 else None
                change = None if record.ltp is None or baseline is None else record.ltp - baseline
                data[f"ltp_delta_{window}s"] = change
                data[f"ltp_change_pct_{window}s"] = (change / baseline * 100.0) if change is not None and baseline else None
                data[f"ltp_velocity_{window}s"] = (change / window) if change is not None else None
            quote_valid = record.bid is not None and record.ask is not None and record.bid > 0 and record.ask > 0 and record.ask >= record.bid
            mid = ((record.bid + record.ask) / 2.0) if quote_valid else None
            spread = (record.ask - record.bid) if quote_valid else None
            data["mid_price"] = mid
            data["spread"] = spread
            data["spread_pct"] = (spread / mid * 100.0) if spread is not None and mid and mid > 0 else None
            total_qty = (record.bid_qty or 0) + (record.ask_qty or 0)
            data["quote_imbalance"] = ((record.bid_qty or 0) - (record.ask_qty or 0)) / total_qty if total_qty > 0 else None
            data["microprice"] = ((record.ask * (record.bid_qty or 0) + record.bid * (record.ask_qty or 0)) / total_qty) if quote_valid and total_qty > 0 else None
            for window, index in quote_indices.items():
                quote_baseline = ticks[index] if index >= 0 else None
                for side, current_qty, index in (("bid", record.bid_qty, 4), ("ask", record.ask_qty, 5)):
                    baseline_qty = quote_baseline[index] if quote_baseline is not None else None
                    data[f"{side}_qty_delta_{window}s"] = current_qty - baseline_qty if current_qty is not None and baseline_qty is not None else None
                baseline_spread = (quote_baseline[3] - quote_baseline[2]) if quote_baseline is not None and quote_baseline[2] is not None and quote_baseline[3] is not None else None
                data[f"spread_delta_{window}s"] = spread - baseline_spread if spread is not None and baseline_spread is not None else None
            for window, cutoff in cutoffs.items():
                data[f"tick_rate_{window}s"] = len(ticks) - bisect_left(ticks, cutoff, key=_HISTORY_TIMESTAMP)
            result.append(data)
        return result


    def durable_admission_failed(self) -> bool:
        with self._lock:
            return self._admission_failed

    def clear_durable_admission_failed(self, *, expected_admission_errors: int | None = None) -> bool:
        with self._lock:
            if (expected_admission_errors is not None
                    and self._admission_errors != expected_admission_errors):
                return False
            self._admission_failed = False
            return True

    def strategy_tape_snapshot(self, *, limit: int = 180, include_arrivals: bool = False):
        """Bounded, best-effort references to active index/future observations.

        No journal/cache writes, serialization, callbacks or waiting on a busy
        feed lock. Ambiguous contract ownership is excluded rather than guessed.
        """
        from itertools import islice

        if not self._lock.acquire(blocking=False):
            return None
        try:
            if self._allowed_keys is None or self._admission_failed:
                return ({}, {}) if include_arrivals else {}
            result = {}
            arrivals = {}
            # The existing accepted-arrival index already tracks only VPT-X
            # instruments. Never sweep the option universe while holding the
            # feed state lock; no extra admission-path writes are necessary.
            for key in self._vptx_arrivals:
                record = self._latest.get(key)
                if record is None or key not in self._allowed_keys:
                    continue
                symbol = str(record.underlying or "").upper()
                kind = record.instrument_type.value
                if symbol not in {"NIFTY", "BANKNIFTY"} or kind not in {"index", "future"}:
                    continue
                pair = (symbol, kind)
                if pair in result:
                    result[pair] = ()  # More than one active identity: fail closed.
                    arrivals.pop(pair, None)
                    continue
                history = self._observation_history.get(key, ())
                result[pair] = tuple(reversed(tuple(islice(reversed(history), min(180, max(1, limit))))))
                if include_arrivals:
                    arrivals[pair] = tuple(self._vptx_arrivals.get(key, ()))
            return (result, arrivals) if include_arrivals else result
        finally:
            self._lock.release()

    def incremental_option_arrivals(
        self,
        underlying: str,
        tokens,
        *,
        since_seq: int = 0,
        generation: int | None = None,
        exchange: str | None = None,
        segment: str | None = None,
    ) -> dict[str, Any]:
        """Return only new accepted option arrivals since (generation, since_seq) plus latest refs.

        Holds _lock only for O(1) cursor check + O(delta) reference slice;
        no sorting, dict serialization, or full-history copying on steady-state ticks.
        """
        symbol = str(underlying or "").strip().upper()
        requested = tuple(dict.fromkeys(str(token) for token in tokens if str(token)))
        wanted_exchange = str(exchange or "").strip().upper()
        wanted_segment = str(segment or "").strip().upper()
        with self._lock:
            current_gen = self._option_arrival_generation
            latest_seq = self._option_arrival_seq.get(symbol, 0)
            latest_records = tuple(
                record
                for token in requested
                for record in self._latest_by_token.get(token, {}).values()
                if (not wanted_exchange or record.instrument.exchange.strip().upper() == wanted_exchange)
                and (not wanted_segment or record.instrument.segment.strip().upper() == wanted_segment)
            )
            if generation is None:
                keys = {
                    key
                    for token in requested
                    for key, rec in self._latest_by_token.get(token, {}).items()
                    if (not wanted_exchange or rec.instrument.exchange.strip().upper() == wanted_exchange)
                    and (not wanted_segment or rec.instrument.segment.strip().upper() == wanted_segment)
                }
                histories = tuple(tuple(self._observation_history.get(key, ())) for key in keys)
                counts = {
                    key: self._option_observation_counts[key]
                    for key in keys
                    if key in self._option_observation_counts
                }
                return {
                    "mode": "BASELINE",
                    "generation": current_gen,
                    "seq": latest_seq,
                    "records": tuple(rec for hist in histories for rec in hist),
                    "latest_records": latest_records,
                    "counts": counts,
                    "overrun": False,
                    "gap": 0,
                    "generation_reset": False,
                }
            if generation != current_gen:
                return {
                    "mode": "RESET",
                    "generation": current_gen,
                    "seq": latest_seq,
                    "records": (),
                    "latest_records": latest_records,
                    "counts": {},
                    "overrun": False,
                    "gap": 0,
                    "generation_reset": True,
                }
            tape = self._option_arrivals.get(symbol)
            if not tape:
                if since_seq < latest_seq:
                    return {
                        "mode": "OVERRUN",
                        "generation": current_gen,
                        "seq": latest_seq,
                        "records": (),
                        "latest_records": latest_records,
                        "counts": {},
                        "overrun": True,
                        "gap": latest_seq - since_seq,
                        "generation_reset": False,
                    }
                return {
                    "mode": "INCREMENTAL",
                    "generation": current_gen,
                    "seq": latest_seq,
                    "records": (),
                    "latest_records": latest_records,
                    "counts": {},
                    "overrun": False,
                    "gap": 0,
                    "generation_reset": False,
                }
            first_seq = tape[0][0]
            last_seq = tape[-1][0]
            if since_seq == last_seq:
                new_records = ()
                overrun = False
                gap = 0
            elif since_seq > last_seq:
                return {
                    "mode": "RESET",
                    "generation": current_gen,
                    "seq": last_seq,
                    "records": (),
                    "latest_records": latest_records,
                    "counts": {},
                    "overrun": True,
                    "gap": 0,
                    "generation_reset": True,
                }
            elif since_seq >= first_seq - 1:
                idx = bisect_right(tape, since_seq, key=_HISTORY_TIMESTAMP)
                new_records = tuple(rec for _, rec in islice(tape, idx, None))
                overrun = False
                gap = 0
            else:
                gap = (first_seq - 1) - since_seq
                overrun = True
                new_records = tuple(rec for _, rec in tape)
            return {
                "mode": "OVERRUN" if overrun else "INCREMENTAL",
                "generation": current_gen,
                "seq": last_seq,
                "records": new_records,
                "latest_records": latest_records,
                "counts": {},
                "overrun": overrun,
                "gap": gap,
                "generation_reset": False,
            }

    def observation_live_window_for_tokens(self, tokens, *, exchange: str | None = None, segment: str | None = None):
        """Atomically capture bounded references and accepted option counts.

        Counts distinguish bounded in-memory window overruns from durable
        recording loss. The broker timestamps do not serve as arrival cursors.
        """
        requested = {str(token) for token in tokens if str(token)}
        wanted_exchange = str(exchange or "").strip().upper()
        wanted_segment = str(segment or "").strip().upper()
        with self._lock:
            keys = {key for token in requested for key in self._latest_by_token.get(token, {})}
            histories = tuple(tuple(self._observation_history.get(key, ())) for key in keys)
            counts = {key: self._option_observation_counts[key] for key in keys
                      if key in self._option_observation_counts
                      and (not wanted_exchange or key.split(":", 2)[0].upper() == wanted_exchange)
                      and (not wanted_segment or key.split(":", 2)[1].upper() == wanted_segment)}
        # Capture references at one state boundary; venue filtering and
        # sorting need not hold the feed writer's lock.
        rows = [
            record for history in histories for record in history
            if (not wanted_exchange or record.instrument.exchange.strip().upper() == wanted_exchange)
            and (not wanted_segment or record.instrument.segment.strip().upper() == wanted_segment)
        ]
        rows.sort(key=lambda record: (record.timestamp_ns, str(record.instrument.value)))
        return tuple(rows), counts

    def observation_references_for_tokens(self, tokens, *, exchange: str | None = None, segment: str | None = None) -> tuple[MarketDataRecord, ...]:
        return self.observation_live_window_for_tokens(tokens, exchange=exchange, segment=segment)[0]

    def observation_history_for_tokens(self, tokens, *, exchange: str | None = None, segment: str | None = None) -> tuple[dict[str, Any], ...]:
        """Compatibility reader for bounded accepted source history."""
        return tuple(record.as_dict() for record in self.observation_references_for_tokens(
            tokens, exchange=exchange, segment=segment))


    def latest(self, key: str) -> Any | None:
        with self._lock:
            record = self._latest.get(str(key))
        if record is None:
            return None
        # Return latest-known data regardless of exchange-to-server delivery delay.
        return record



    def snapshot(self) -> dict[str, Any]:
        now = time_ns()
        with self._lock:
            latest = tuple(self._latest.items())
            accepted = self._accepted
            stale = self._stale_dropped
            invalid_timestamp_dropped = self._invalid_timestamp_dropped
            out_of_order = self._out_of_order
            delayed_processed = self._delayed_processed
            capacity_dropped = self._capacity_dropped
            retired_dropped = self._retired_dropped
            publish_errors = self._publish_errors
            cache_publish_errors = self._cache_publish_errors
            observe_errors = self._observe_errors
            admission_errors = self._admission_errors
            transient_backpressure_errors = self._transient_backpressure_errors
            admission_failed = self._admission_failed
            admission_rejected = self._admission_rejected
            durable_admitted = self._durable_admitted
            journaled_not_live_published = self._journaled_not_live_published
            journaled_not_live_published_by_reason = dict(
                self._journaled_not_live_published_by_reason
            )
            callback_stage_timing = dict(self._callback_timing)
        ages = {key: max(0, (now - record.timestamp_ns) / 1e9) for key, record in latest}
        fresh = sum(age <= self.max_age_ns / 1e9 for age in ages.values())
        feed_health_by_group: dict[str, dict[str, Any]] = {}
        for key, record in latest:
            if type(record) is MarketDataRecord:
                # Health needs only identity fields, not a provider payload.
                underlying = str(record.underlying or "").strip().upper()
                instrument_type = record.instrument_type.value
                option_type = record.option_type.value if record.option_type else None
            else:
                data = record.as_dict()
                underlying = str(data.get("underlying") or "").strip().upper()
                instrument_type = str(data.get("instrument_type") or "").strip().lower()
                option_type = data.get("option_type")
            if underlying not in {"NIFTY", "BANKNIFTY"} or instrument_type not in {"index", "option", "future"}:
                continue
            age_ns = now - record.timestamp_ns
            age_seconds = max(0.0, age_ns / 1e9)
            group_key = f"{underlying}:{instrument_type}"
            group = feed_health_by_group.setdefault(
                group_key,
                {
                    "underlying": underlying, "instrument_type": instrument_type,
                    "count": 0, "fresh_count": 0, "stale_count": 0,
                    "max_age_seconds": 0.0,
                    "ce_count": 0, "pe_count": 0,
                    "ce_fresh_count": 0, "pe_fresh_count": 0,
                },
            )
            group["count"] += 1
            group["max_age_seconds"] = max(group["max_age_seconds"], age_seconds)
            is_fresh = -1_000_000_000 <= age_ns <= self.max_age_ns
            if is_fresh:
                group["fresh_count"] += 1
            else:
                group["stale_count"] += 1
            if instrument_type == "option":
                option_side = str(option_type or "").strip().upper()
                if option_side in {"CE", "PE"}:
                    group[f"{option_side.lower()}_count"] += 1
                    if is_fresh:
                        group[f"{option_side.lower()}_fresh_count"] += 1
        return {
            "instrument_count": len(latest),
            "fresh_count": fresh,
            "stale_count": len(ages) - fresh,
            "feed_fresh": bool(ages) and fresh == len(ages),
            "feed_health_by_group": feed_health_by_group,
            "max_age_seconds": self.max_age_ns / 1e9,
            "max_feed_age_seconds": max(ages.values(), default=None),
            "accepted_ticks": accepted,
            "stale_ticks_dropped": stale,
            "invalid_timestamp_ticks_dropped": invalid_timestamp_dropped,
            "out_of_order_ticks_dropped": out_of_order,
            "delayed_ticks_processed": delayed_processed,
            "capacity_ticks_dropped": capacity_dropped,
            "retired_contract_ticks_dropped": retired_dropped,
            "publish_callback_errors": publish_errors,
            "cache_publish_errors": cache_publish_errors,
            "observation_callback_errors": observe_errors,
            "durable_admission_errors": admission_errors,
            "durable_backpressure_errors": transient_backpressure_errors,
            "durable_admission_failed": admission_failed,
            "durable_admission_rejected": admission_rejected,
            "durable_admitted_ticks": durable_admitted,
            "journaled_not_live_published_ticks": journaled_not_live_published,
            "journaled_not_live_published_by_reason": journaled_not_live_published_by_reason,
            "callback_stage_timing": callback_stage_timing,
        }

