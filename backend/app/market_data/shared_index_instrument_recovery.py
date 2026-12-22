"""Instrument-scoped recovery for provider-sequence gaps.

Recovery is deliberately separate from the market-data event callback. A gap
queues a bounded control-plane task; it never performs REST or subscription
I/O on a broker callback thread. FULL quote snapshots are diagnostic current
state only and are never converted into synthetic MarketDataRecord events.
"""
from __future__ import annotations

from queue import Empty, Full, Queue
from threading import Event, RLock, Thread, current_thread
from time import monotonic, time_ns
from typing import Any, Callable

from .contracts import InstrumentKey


class SharedIndexInstrumentRecoverySupervisor:
    def __init__(
        self,
        *,
        descriptor_for_key: Callable[[InstrumentKey], Any],
        snapshot_provider: Callable[[Any], dict[str, Any]] | None,
        resubscribe: Callable[[InstrumentKey], dict[str, Any]],
        queue_capacity: int = 128,
        min_snapshot_interval_seconds: float = 1.05,
        clock: Callable[[], float] = monotonic,
        clock_ns: Callable[[], int] = time_ns,
    ) -> None:
        if isinstance(queue_capacity, bool) or not isinstance(queue_capacity, int) or queue_capacity < 1:
            raise ValueError("queue_capacity must be a positive integer")
        if min_snapshot_interval_seconds < 0:
            raise ValueError("min_snapshot_interval_seconds must be non-negative")
        self._descriptor_for_key = descriptor_for_key
        self._snapshot_provider = snapshot_provider
        self._resubscribe = resubscribe
        self._queue: Queue = Queue(maxsize=queue_capacity)
        self._min_snapshot_interval = float(min_snapshot_interval_seconds)
        self._clock = clock
        self._clock_ns = clock_ns
        self._lock = RLock()
        self._stop = Event()
        self._worker: Thread | None = None
        self._running = False
        self._pending: set[str] = set()
        self._by_instrument: dict[str, dict[str, Any]] = {}
        self._last_snapshot_at = 0.0
        self._metrics = {
            "gap_requests": 0,
            "coalesced_requests": 0,
            "queue_rejections": 0,
            "recovery_attempts": 0,
            "snapshot_successes": 0,
            "snapshot_failures": 0,
            "resubscribe_sent": 0,
            "resubscribe_failures": 0,
            "live_observation_resumed": 0,
            "pre_resubscribe_observations_ignored": 0,
            "unverifiable_receive_time_ignored": 0,
        }

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            if self._worker is not None and self._worker.is_alive():
                raise RuntimeError("instrument recovery worker is still draining")
            if not self._queue.empty():
                raise RuntimeError("instrument recovery cannot start with retained requests")
            self._stop.clear()
            self._running = True
            self._worker = Thread(
                target=self._run,
                name="shared-index-instrument-recovery",
                daemon=True,
            )
            self._worker.start()

    def request(
        self,
        key: InstrumentKey,
        *,
        session_id: str | None,
        previous_sequence: int | None,
        current_sequence: int | None,
    ) -> bool:
        instrument_key = key.value
        requested_at_ns = self._clock_ns()
        with self._lock:
            self._metrics["gap_requests"] += 1
            if not self._running or self._stop.is_set():
                self._metrics["queue_rejections"] += 1
                return False
            if instrument_key in self._pending:
                self._metrics["coalesced_requests"] += 1
                return True
            request = {
                "key": key,
                "session_id": session_id,
                "previous_sequence": previous_sequence,
                "current_sequence": current_sequence,
                "requested_at_ns": requested_at_ns,
            }
            try:
                self._queue.put_nowait(request)
            except Full:
                self._metrics["queue_rejections"] += 1
                self._by_instrument[instrument_key] = {
                    "status": "RECOVERY_QUEUE_FULL",
                    "session_id": session_id,
                    "previous_sequence": previous_sequence,
                    "current_sequence": current_sequence,
                    "updated_at_ns": requested_at_ns,
                    "gap_recovered": False,
                    "replay_status": "NOT_SUPPORTED_NO_HISTORICAL_TICK_REPLAY",
                }
                return False
            self._pending.add(instrument_key)
            self._by_instrument[instrument_key] = {
                "status": "QUEUED",
                "session_id": session_id,
                "previous_sequence": previous_sequence,
                "current_sequence": current_sequence,
                "requested_at_ns": requested_at_ns,
                "gap_recovered": False,
                "replay_status": "NOT_SUPPORTED_NO_HISTORICAL_TICK_REPLAY",
            }
            return True

    def _wait_for_snapshot_slot(self) -> None:
        if self._snapshot_provider is None:
            return
        delay = self._min_snapshot_interval - (self._clock() - self._last_snapshot_at)
        if delay > 0:
            self._stop.wait(delay)
        self._last_snapshot_at = self._clock()

    def _process(self, request: dict[str, Any]) -> None:
        key: InstrumentKey = request["key"]
        name = key.value
        with self._lock:
            self._metrics["recovery_attempts"] += 1
            self._by_instrument[name]["status"] = "SNAPSHOT_PENDING"
            self._by_instrument[name]["updated_at_ns"] = self._clock_ns()

        snapshot: dict[str, Any] | None = None
        snapshot_error: str | None = None
        descriptor = None
        try:
            descriptor = self._descriptor_for_key(key)
            if descriptor is None:
                raise LookupError(f"active instrument descriptor unavailable: {name}")
            if self._snapshot_provider is None:
                snapshot_error = "FULL quote snapshot provider is not configured"
                with self._lock:
                    self._metrics["snapshot_failures"] += 1
            else:
                self._wait_for_snapshot_slot()
                # Shutdown may be requested while the rate limiter waits.
                # Do not start a new provider request after cancellation.
                if self._stop.is_set():
                    return
                candidate = self._snapshot_provider(descriptor)
                if not isinstance(candidate, dict) or candidate.get("status") != "SNAPSHOT_RECEIVED":
                    raise RuntimeError("snapshot provider returned no confirmed FULL quote")
                snapshot = candidate
                with self._lock:
                    self._metrics["snapshot_successes"] += 1
        except Exception as exc:
            snapshot_error = f"{type(exc).__name__}: {exc}"[:240]
            with self._lock:
                self._metrics["snapshot_failures"] += 1

        snapshot_status = (
            "SNAPSHOT_RECEIVED_DIAGNOSTIC_ONLY" if snapshot is not None
            else "SNAPSHOT_UNAVAILABLE"
        )
        with self._lock:
            state = self._by_instrument[name]
            state.update({
                "status": "RESUBSCRIBE_PENDING",
                "snapshot_status": snapshot_status,
                "snapshot": snapshot,
                "snapshot_error": snapshot_error,
                "updated_at_ns": self._clock_ns(),
                "gap_recovered": False,
                "replay_status": "NOT_SUPPORTED_NO_HISTORICAL_TICK_REPLAY",
                "strategy_input_modified": False,
            })

        resubscribe_result: dict[str, Any] | None = None
        resubscribe_error: str | None = None
        # A slow provider snapshot can finish after stop was requested.
        # Never issue a late resubscribe during broker teardown.
        if self._stop.is_set():
            return
        try:
            resubscribe_result = self._resubscribe(key)
            if not isinstance(resubscribe_result, dict) or resubscribe_result.get("subscription_request_sent") is not True:
                raise RuntimeError("targeted resubscribe did not confirm request submission")
            with self._lock:
                self._metrics["resubscribe_sent"] += 1
                state = self._by_instrument[name]
                state["status"] = "RESUBSCRIBE_SENT_WAITING_FOR_LIVE_OBSERVATION"
                state["resubscribe"] = resubscribe_result
                state["resubscribe_completed_at_ns"] = self._clock_ns()
                state["updated_at_ns"] = state["resubscribe_completed_at_ns"]
        except Exception as exc:
            resubscribe_error = f"{type(exc).__name__}: {exc}"[:240]
            with self._lock:
                self._metrics["resubscribe_failures"] += 1
                state = self._by_instrument[name]
                state.update({
                    "status": "RESUBSCRIBE_FAILED",
                    "resubscribe_error": resubscribe_error,
                    "updated_at_ns": self._clock_ns(),
                })

    def _run(self) -> None:
        while not self._stop.is_set() or not self._queue.empty():
            try:
                request = self._queue.get(timeout=0.05)
            except Empty:
                continue
            key: InstrumentKey = request["key"]
            try:
                self._process(request)
            except Exception as exc:
                with self._lock:
                    self._by_instrument[key.value] = {
                        "status": "RECOVERY_WORKER_ERROR",
                        "error": f"{type(exc).__name__}: {exc}"[:240],
                        "updated_at_ns": self._clock_ns(),
                        "gap_recovered": False,
                        "replay_status": "NOT_SUPPORTED_NO_HISTORICAL_TICK_REPLAY",
                    }
            finally:
                with self._lock:
                    self._pending.discard(key.value)
                self._queue.task_done()

    def observe_live(
        self,
        key: InstrumentKey,
        *,
        session_id: str | None,
        sequence_status: str,
        record: Any = None,
        event_id: str | None = None,
        durable_admission_acknowledged: bool = False,
    ) -> None:
        with self._lock:
            if not self._running:
                return
            state = self._by_instrument.get(key.value)
            if not state or state.get("status") != "RESUBSCRIBE_SENT_WAITING_FOR_LIVE_OBSERVATION":
                return
            # The event that exposed the gap may be processed after the
            # recovery worker has already completed its snapshot/resubscribe.
            # It is not evidence of post-recovery continuity.
            if sequence_status == "GAP":
                state["gap_trigger_event_observed_after_resubscribe"] = True
                return
            # A queued frame received before completion of the resubscribe
            # is not evidence of recovery, even if processed afterwards.
            received = getattr(record, "received_at_wall_ns", None)
            completed = state.get("resubscribe_completed_at_ns")
            if type(received) is not int or received <= 0 or type(completed) is not int:
                self._metrics["unverifiable_receive_time_ignored"] += 1
                return
            if received <= completed or received > self._clock_ns():
                self._metrics["pre_resubscribe_observations_ignored"] += 1
                return
            state["last_live_sequence_status"] = sequence_status
            state["last_live_observation_at_ns"] = self._clock_ns()
            state["durable_replay_live_reconciliation"] = {
                "event_id": event_id,
                "live_state_accepted": True,
                "durable_admission_acknowledged": bool(durable_admission_acknowledged),
                "local_replay_source": (
                    "DURABLE_SHARED_INDEX_JOURNAL" if durable_admission_acknowledged
                    else "NOT_CONFIGURED"
                ),
                "broker_historical_tick_replay": "UNSUPPORTED_OR_NOT_EXPOSED",
            }
            if session_id != state.get("session_id"):
                state["status"] = "NEW_PROVIDER_SESSION_OBSERVED_GAP_UNRECOVERED"
            else:
                state["status"] = "LIVE_OBSERVATION_RESUMED_GAP_UNRECOVERED"
            snapshot = state.get("snapshot") or {}
            snapshot_ltp = snapshot.get("ltp") if isinstance(snapshot, dict) else None
            live_ltp = getattr(record, "ltp", None)
            if (
                isinstance(snapshot_ltp, (int, float)) and not isinstance(snapshot_ltp, bool)
                and isinstance(live_ltp, (int, float)) and not isinstance(live_ltp, bool)
            ):
                state["snapshot_ltp"] = float(snapshot_ltp)
                state["first_live_ltp_after_resubscribe"] = float(live_ltp)
                state["snapshot_to_live_ltp_delta"] = round(float(live_ltp) - float(snapshot_ltp), 8)
                state["snapshot_live_reconciliation"] = "CURRENT_STATE_VALUES_COMPARED"
            else:
                state["snapshot_live_reconciliation"] = "LIVE_OBSERVED_BUT_VALUE_COMPARISON_UNAVAILABLE"
            state["first_live_exchange_timestamp_ns"] = getattr(record, "exchange_timestamp_ns", None)
            state["gap_recovered"] = False
            state["historical_gap_status"] = "UNRECOVERED_NO_TICK_REPLAY"
            self._metrics["live_observation_resumed"] += 1

    def stop(self, *, timeout: float = 5.0, drain: bool = True) -> bool:
        with self._lock:
            self._running = False
            self._stop.set()
            if not drain:
                while True:
                    try:
                        request = self._queue.get_nowait()
                    except Empty:
                        break
                    else:
                        self._pending.discard(request["key"].value)
                        self._queue.task_done()
        worker = self._worker
        if worker is not None and worker is not current_thread():
            worker.join(timeout=max(0.0, timeout))
        return worker is None or not worker.is_alive()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "enabled": self._running,
                "worker_alive": self._worker is not None and self._worker.is_alive(),
                "queue_depth": self._queue.qsize(),
                "queue_capacity": self._queue.maxsize,
                "pending_instruments": len(self._pending),
                "metrics": dict(self._metrics),
                "by_instrument": {key: dict(value) for key, value in self._by_instrument.items()},
                "recovery_policy": (
                    "FULL_QUOTE_SNAPSHOT_DIAGNOSTIC_ONLY_THEN_TARGETED_RESUBSCRIBE; "
                    "NO_SYNTHETIC_TICKS; NO_HISTORICAL_TICK_REPLAY"
                ),
            }
