"""Live IV decisions never enter the destination SQL transaction.

Two bounded owners stage immutable operations to an independent FULL-sync FIFO
spool and materialize them using the existing alert store. A receipt is not
publication; only the destination transaction may create a Telegram outbox row.
Restart drains previously staged writes, never historical market-data replay.
"""
from __future__ import annotations

from collections import deque
from dataclasses import asdict
from datetime import datetime
from hashlib import sha256
import json
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from time import monotonic, sleep
from typing import Any

from ..durable_spool import DurableIVSpool
from ..engine import ScannerConfig
from .models import AlertCandidate, AlertState


class PersistenceBackpressure(RuntimeError):
    pass


class AsyncIVAlertPersistence:
    """Single FIFO materializer; explicit bounded ingress, no silent eviction."""

    def __init__(self, path, store, persist_early_move, *, on_committed=None,
                 capacity=2048, max_pending=100_000, spool_factory=DurableIVSpool):
        self.path = path
        self.store = store
        self._persist_early_move = persist_early_move
        self._on_committed = on_committed
        self._spool_factory = spool_factory
        self._max_pending = max_pending
        self._queue = Queue(maxsize=capacity)
        self._lock = Lock()
        self._stop = Event()
        self._ready = Event()
        self._stage_done = Event()
        self._wake = Event()
        self._stage_thread = self._drain_thread = None
        self._spool = None
        self._accepting = False
        self._pending = set()
        self._history = {}
        self._decisions = deque(maxlen=256)
        self._metrics = dict(accepted=0, staged=0, materialized=0, rejected=0,
                             stage_errors=0, destination_errors=0, observer_errors=0)
        self._stage_error = self._destination_error = None
        self._consecutive_stage_errors = 0
        self._consecutive_destination_errors = 0
        self._durable_pending = None

    def start(self):
        with self._lock:
            if self._accepting:
                return
            if any(t is not None and t.is_alive() for t in (self._stage_thread, self._drain_thread)):
                raise RuntimeError("IV_ALERT_PERSISTENCE_OWNERSHIP_PENDING")
            if self._pending or not self._queue.empty():
                raise RuntimeError("IV_ALERT_PERSISTENCE_UNDRAINED")
            self._stop.clear()
            self._ready.clear()
            self._stage_done.clear()
            self._accepting = True
            self._stage_thread = Thread(target=self._stage, name="iv-alert-durable-stage", daemon=True)
            self._drain_thread = Thread(target=self._drain, name="iv-alert-destination", daemon=True)
            self._stage_thread.start()
            self._drain_thread.start()

    def _offer(self, operation, payload):
        try:
            # Freeze caller-owned metadata and validate serialization before
            # admitting; never let an unserializable item poison a FIFO.
            data = json.loads(json.dumps({"operation": operation, "payload": payload},
                                         sort_keys=True, allow_nan=False, default=str))
            identity = sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        except (TypeError, ValueError, OverflowError, RecursionError):
            with self._lock:
                self._metrics["rejected"] += 1
            return "INVALID_PAYLOAD"
        with self._lock:
            if not self._accepting:
                self._metrics["rejected"] += 1
                return "NOT_ACCEPTING"
            if identity in self._pending:
                return "PENDING"
            try:
                self._queue.put_nowait((identity, data))
            except Full:
                self._metrics["rejected"] += 1
                return "QUEUE_FULL"
            self._pending.add(identity)
            self._metrics["accepted"] += 1
        return "PENDING"

    @staticmethod
    def _record_admission_receipt(status):
        # Queue admission is intentionally non-blocking, but it is NOT a
        # crash-durable receipt: the stage worker has not necessarily committed
        # the item to SQLite yet. Never expose that volatile interval as a
        # generic PENDING/durable acceptance to callers.
        if status == "PENDING":
            return {
                "accepted": False,
                "durable": False,
                "admission": "VOLATILE_QUEUE",
                "reason": "PERSISTENCE_VOLATILE_PENDING",
            }
        return {
            "accepted": False,
            "durable": False,
            "admission": "REJECTED",
            "reason": "PERSISTENCE_" + status,
        }

    def record(self, candidate, *, context=None):
        status = self._offer("record", {"candidate": asdict(candidate), "context": context or {}})
        return self._record_admission_receipt(status)

    def record_conflict(self, candidate):
        status = self._offer("record_conflict", asdict(candidate))
        return self._record_admission_receipt(status)

    def expire_session_alerts(self, *, now):
        if self._offer("expire", {"now": now.isoformat()}) != "PENDING":
            raise PersistenceBackpressure("IV_ALERT_EXPIRY_WRITE_NOT_ADMITTED")
        return 0

    def invalidate_breached_oi_walls(self, **kwargs):
        if self._offer("invalidate", kwargs) != "PENDING":
            raise PersistenceBackpressure("IV_ALERT_INVALIDATION_WRITE_NOT_ADMITTED")
        return 0

    def early_move(self, stream_id, config, spot, payload):
        return self._offer("early_move", {"stream_id": stream_id, "config": asdict(config),
                                          "spot": spot, "result": payload})

    def latest(self, *, limit=30, underlying):
        with self._lock:
            return list(self._history.get(underlying, ()))[:limit]

    def health(self):
        with self._lock:
            return {**self._metrics, "memory_pending": len(self._pending),
                    "queue_depth": self._queue.qsize(), "durable_pending": self._durable_pending,
                    "stage_error": self._stage_error, "destination_error": self._destination_error,
                    "consecutive_stage_errors": self._consecutive_stage_errors,
                    "consecutive_destination_errors": self._consecutive_destination_errors,
                    "degraded": bool(self._stage_error or self._destination_error),
                    "history_ready": sorted(self._history), "accepting": self._accepting,
                    "stage_alive": bool(self._stage_thread and self._stage_thread.is_alive()),
                    "destination_alive": bool(self._drain_thread and self._drain_thread.is_alive())}

    def decision_at(self, underlying, observed_at_ns):
        with self._lock:
            return [dict(result) for symbol, stamp, result in self._decisions
                    if symbol == underlying and stamp == observed_at_ns]

    def _stage(self):
        # Keep the oldest un-staged item owned even if spool disk is full or
        # temporarily inaccessible. stop() has a bounded join; a timed-out
        # owner keeps its FIFO item and retries at a bounded rate.
        try:
            stage_backoff = 0.1
            while self._spool is None:
                try:
                    self._spool = self._spool_factory(self.path, max_pending=self._max_pending)
                    with self._lock:
                        self._stage_error = None
                        self._consecutive_stage_errors = 0
                except Exception as exc:
                    with self._lock:
                        self._stage_error = type(exc).__name__
                        self._metrics["stage_errors"] += 1
                        self._consecutive_stage_errors += 1
                    # After admission closes, retain admitted volatile items
                    # until the spool opens. An empty owner may exit safely.
                    with self._lock:
                        if self._stop.is_set() and not self._pending:
                            return
                    sleep(stage_backoff)
                    stage_backoff = min(2.0, stage_backoff * 2.0)
            self._ready.set()
            self._wake.set()
            append_backoff = 0.1
            while not self._stop.is_set() or not self._queue.empty():
                try:
                    identity, data = self._queue.get(timeout=.1)
                except Empty:
                    continue
                while True:
                    try:
                        self._spool.append(identity, data)
                    except Exception as exc:
                        with self._lock:
                            self._stage_error = type(exc).__name__
                            self._metrics["stage_errors"] += 1
                            self._consecutive_stage_errors += 1
                        # A set stop event would return immediately on every
                        # retry and spin forever. Keep the oldest FIFO item
                        # owned, but back off even after stop() times out.
                        sleep(append_backoff)
                        append_backoff = min(2.0, append_backoff * 2.0)
                    else:
                        append_backoff = 0.1
                        with self._lock:
                            self._metrics["staged"] += 1
                            self._stage_error = None
                            self._consecutive_stage_errors = 0
                            self._pending.discard(identity)
                        self._queue.task_done()
                        self._wake.set()
                        break
        finally:
            self._stage_done.set()
            self._wake.set()

    def _materialize(self, data):
        operation, payload = data["operation"], data["payload"]
        if operation in {"record", "record_conflict"}:
            context = payload.get("context", {}) if operation == "record" else {}
            raw_candidate = payload.get("candidate", payload)
            candidate = AlertCandidate(**{**raw_candidate, "state": AlertState(raw_candidate["state"])})
            result = getattr(self.store, operation)(candidate)
            return candidate, result, operation, context
        if operation == "early_move":
            self._persist_early_move(payload["stream_id"], ScannerConfig(**payload["config"]),
                                     payload["spot"], payload["result"])
        elif operation == "expire":
            self.store.expire_session_alerts(now=datetime.fromisoformat(payload["now"]))
        elif operation == "invalidate":
            self.store.invalidate_breached_oi_walls(**payload)
        else:
            raise ValueError("UNKNOWN_IV_ALERT_PENDING_OPERATION")
        return None

    def _refresh_history(self):
        for symbol in ("NIFTY", "BANKNIFTY"):
            try:
                rows = self.store.latest(limit=30, underlying=symbol)
            except Exception:
                # Observational reads do not affect destination ACK ownership.
                continue
            with self._lock:
                self._history[symbol] = tuple(rows)

    def _drain(self):
        while not self._ready.wait(.1):
            if self._stage_done.is_set():
                return
        last_history = 0.
        retry_after = 0.
        dest_backoff = 0.1
        while True:
            self._wake.clear()
            try:
                rows = self._spool.peek(1)
                if not rows:
                    with self._lock:
                        self._durable_pending = 0
                        self._destination_error = None
                        self._consecutive_destination_errors = 0
                    if self._stage_done.is_set():
                        # Stage may have committed its last item after peek()
                        # returned empty but before stage_done was set.
                        if not self._spool.peek(1):
                            return
                        continue
                    if monotonic() - last_history >= 5:
                        self._refresh_history()
                        last_history = monotonic()
                    self._wake.wait(.1)
                    continue
                # The exact count is obtained outside every live-facing lock.
                pending = self._spool.pending_count()
                with self._lock:
                    self._durable_pending = pending
                if monotonic() < retry_after:
                    wait_for = min(.1, max(0., retry_after - monotonic()))
                    Event().wait(wait_for)
                    continue
                row_id, _identity, data = rows[0]
                receipt = self._materialize(data)
                # Acknowledge only after the existing store transaction has
                # committed. All operation handlers are idempotent on retry.
                self._spool.acknowledge([row_id])
                dest_backoff = 0.1
                with self._lock:
                    self._durable_pending = max(0, pending - 1)
                    self._metrics["materialized"] += 1
                    self._destination_error = None
                    self._consecutive_destination_errors = 0
                    if receipt is not None and receipt[2] == "record":
                        candidate, result, _, _context = receipt
                        self._decisions.append((candidate.underlying, candidate.observed_at_ns, result))
                if receipt is not None and self._on_committed is not None:
                    try:
                        self._on_committed(*receipt)
                    except Exception:
                        with self._lock:
                            self._metrics["observer_errors"] += 1
                # Refresh history at bounded cadence, not on every spot tick.
                if (receipt is not None and receipt[1].get("accepted")) or monotonic() - last_history >= 5:
                    self._refresh_history()
                    last_history = monotonic()
            except Exception as exc:
                with self._lock:
                    self._metrics["destination_errors"] += 1
                    self._consecutive_destination_errors += 1
                    self._destination_error = type(exc).__name__
                Event().wait(dest_backoff)
                retry_after = monotonic() + dest_backoff
                dest_backoff = min(0.5, dest_backoff * 2.0)

    def stop(self, timeout=2.0):
        with self._lock:
            self._accepting = False
            self._stop.set()
            self._wake.set()
            threads = (self._stage_thread, self._drain_thread)
        deadline = monotonic() + timeout
        for worker in threads:
            if worker is not None:
                worker.join(max(0., deadline - monotonic()))
        if any(t is not None and t.is_alive() for t in threads):
            return False
        with self._lock:
            return (not self._pending and self._queue.empty()
                    and (self._stage_thread is None or self._durable_pending == 0)
                    and self._stage_error is None and self._destination_error is None)
