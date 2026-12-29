"""Isolated, advisory-only IV OI state checkpoint worker.

This file is NOT a backup, market-history recorder, replay or order path.
The live evaluator never waits for filesystem operations or durable ACK.
Only the most recent compact current/previous-session checkpoint is kept.
"""
from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import os
import stat
import tempfile
from pathlib import Path
from dataclasses import dataclass
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from time import monotonic, time_ns
from typing import Callable, Iterable

from .models import OptionObservation
from .oi_memory import MINUTE_NS, OISessionMemory
from .quant_observation import BOOK_GAP_NS, QuantObservation

MAX_STATE_BYTES = 4 * 1024 * 1024
MAX_BATCH_ROWS = 64


@dataclass(frozen=True, slots=True)
class OIQuoteObservation:
    """Minimal immutable raw quote input, independent of native IV and spot."""
    token: str
    underlying: str
    expiry: str
    strike: float
    option_type: str
    source_timestamp_ns: int
    oi: int | None
    oi_timestamp_ns: int | None
    # Already available on the accepted OptionQuote. No IV or price-mark
    # substitution, no broker/extra depth subscriptions, no lot inference.
    bid: float | None = None
    ask: float | None = None
    bid_qty: float | None = None
    ask_qty: float | None = None
    ltp: float | None = None
    volume: int | None = None
    depth_same_level_verified: bool = False
    day_volume_counter_verified: bool = False


def _canonical(payload: dict) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _load_checkpoint(path: Path) -> dict | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            raise ValueError("OI checkpoint is not a regular file")
        raw = handle.read(MAX_STATE_BYTES + 1)
    if len(raw) > MAX_STATE_BYTES:
        raise ValueError("OI checkpoint exceeds size limit")
    envelope = json.loads(raw)
    payload, checksum = envelope["payload"], envelope["sha256"]
    actual = hashlib.sha256(_canonical(payload)).hexdigest()
    if not isinstance(checksum, str) or not hmac.compare_digest(checksum, actual):
        raise ValueError("OI checkpoint checksum mismatch")
    return payload


def _write_checkpoint(path: Path, payload: dict) -> None:
    canonical = _canonical(payload)
    raw = _canonical({"payload": payload, "sha256": hashlib.sha256(canonical).hexdigest()})
    if len(raw) > MAX_STATE_BYTES:
        raise ValueError("OI checkpoint exceeds size limit")
    # Same-filesystem temporary, private permissions, durable atomic replace.
    # On failure only our temporary file is removed; existing state stays intact.
    fd, temp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        try:
            os.unlink(temp)
        except FileNotFoundError:
            pass


class OIMemoryLane:
    """One bounded queue, one worker, independent state file and ownership lock.

    A full queue is reported as an advisory observation gap, not loss of raw
    market data. Neither signal authority nor historical recorder is modified.
    """

    def __init__(self, path: str | Path, *, clock_ns: Callable[[], int] = time_ns,
                 checkpoint_seconds: float = 5.0, queue_capacity: int = 32,
                 memory_factory: Callable[[], OISessionMemory] = OISessionMemory):
        self.path = Path(path)
        if not self.path.is_absolute() or self.path.name in {"", ".", ".."}:
            raise ValueError("OI checkpoint path must be an absolute file path")
        if not 0 < checkpoint_seconds <= 60 or not 1 <= queue_capacity <= 256:
            raise ValueError("invalid OI memory lane bounds")
        self._clock_ns = clock_ns
        self._interval = checkpoint_seconds
        self._factory = memory_factory
        self._queue: Queue = Queue(maxsize=queue_capacity)
        self._stop = Event()
        self._guard = Lock()
        self._worker: Thread | None = None
        self._results: dict[str, dict] = {}
        self._dropped = {"NIFTY": 0, "BANKNIFTY": 0}
        self._accepted = 0
        self._processed = 0
        self._persisted = 0
        self._last_checkpoint_ns: int | None = None
        self._status = "STOPPED"
        self._error: str | None = None

    def start(self) -> None:
        with self._guard:
            if self._worker is not None and self._worker.is_alive():
                if self._stop.is_set():
                    raise RuntimeError("OI memory lane is still stopping")
                return
            self._stop.clear()
            # Never replay queued observations from a previous worker lifetime.
            self._queue = Queue(maxsize=self._queue.maxsize)
            self._results = {}
            self._dropped = {"NIFTY": 0, "BANKNIFTY": 0}
            self._accepted = self._processed = self._persisted = 0
            self._last_checkpoint_ns = None
            self._status, self._error = "LOADING", None
            self._worker = Thread(target=self._run, name="iv-oi-session-memory", daemon=True)
            try:
                self._worker.start()
            except Exception:
                self._status, self._error = "UNAVAILABLE", "WORKER_START_FAILED"
                self._worker = None
                raise

    def stop(self, timeout: float = 2.0) -> bool:
        with self._guard:
            self._stop.set()
            worker = self._worker
        if worker is not None:
            worker.join(timeout=timeout)
            if worker.is_alive():
                return False
        return True

    def health(self) -> dict:
        # Guard protects only short in-memory reference/counter swaps, never I/O.
        with self._guard:
            return self._health_locked()

    def _health_locked(self) -> dict:
        return {"checkpoint_status": self._status, "checkpoint_error": self._error,
                "last_checkpoint_at_ns": self._last_checkpoint_ns,
                "accepted_batches": self._accepted, "processed_batches": self._processed,
                "checkpointed_batches": self._persisted,
                "dropped_advisory_batches": sum(self._dropped.values()),
                "queue_depth": self._queue.qsize(),
                "worker_alive": self._worker is not None and self._worker.is_alive()}

    def offer(self, underlying: str, rows: Iterable[OptionObservation | OIQuoteObservation], *,
              window: tuple[str, int, int] | None, now_ns: int,
              roster_complete: bool = True) -> bool:
        if underlying not in self._dropped or window is None or not window[1] <= now_ns < window[2]:
            return False
        # Bounded admission: existing roster only, no disk/broker/ACK wait.
        # Take at most MAX_BATCH_ROWS+1 even if an unexpected iterable is supplied.
        from itertools import islice
        batch = tuple(islice(rows, MAX_BATCH_ROWS+1))
        with self._guard:
            if self._stop.is_set() or self._worker is None or not self._worker.is_alive():
                return False
            if len(batch) > MAX_BATCH_ROWS:
                self._dropped[underlying] += 1
                return False
            try:
                self._queue.put_nowait((underlying, batch, window, now_ns,
                                        self._dropped[underlying], roster_complete))
                self._accepted += 1
                return True
            except Full:
                self._dropped[underlying] += 1
                return False

    def snapshot(self, underlying: str, *, window: tuple[str, int, int] | None,
                 now_ns: int) -> dict:
        base = {"authorization": "OBSERVATION_ONLY", "persistence": "ASYNC_LOCAL_CHECKPOINT",
                "contracts": [], "data_as_of_ns": None}
        with self._guard:
            result = self._results.get(underlying)
            health = self._health_locked()
        if underlying not in self._dropped or window is None or not window[1] <= now_ns < window[2]:
            return {**base, "status": "OUTSIDE_SESSION", "lane": health}
        if not health["worker_alive"]:
            return {**base, "status": "UNAVAILABLE", "lane": health}
        # Never present yesterday's checkpoint as today's live observation.
        if (result is None or result.get("session") != window[0]
                or not 0 < result.get("data_as_of_ns", 0) <= now_ns):
            return {**base, "status": "WARMING", "lane": health}
        age_ns = now_ns-result["data_as_of_ns"]
        delivery = ("STALE_OBSERVATION" if age_ns > MINUTE_NS else
                    "LAGGING" if health["processed_batches"] < health["accepted_batches"] else "CURRENT")
        return {**base, **result, "persistence": "ASYNC_LOCAL_CHECKPOINT",
                "delivery_status": delivery,
                "quant_delivery_status": ("STALE_ADVISORY" if age_ns > BOOK_GAP_NS else delivery),
                "data_age_ms": age_ns/1e6, "lane": health}

    def observe(self, underlying: str, rows: Iterable[OptionObservation | OIQuoteObservation], *,
                window: tuple[str, int, int] | None, now_ns: int,
                roster_complete: bool = True) -> dict:
        self.offer(underlying, rows, window=window, now_ns=now_ns, roster_complete=roster_complete)
        return self.snapshot(underlying, window=window, now_ns=now_ns)

    def _set_status(self, status: str, error: str | None = None) -> None:
        with self._guard:
            self._status, self._error = status, error

    def _run(self) -> None:
        lease = None
        try:
            # Constructing the memory can read a configured calendar. That also
            # happens only on this worker in production, never on the hot path.
            memory = self._factory()
            quant = QuantObservation()
            write_enabled = True
            try:
                self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                lease = os.open(str(self.path)+".lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                saved = _load_checkpoint(self.path)
                if saved is not None:
                    memory.restore_state(saved, now_ns=self._clock_ns())
                self._set_status("READY")
            except Exception as exc:
                # Never overwrite unreadable/corrupt state or another owner's
                # checkpoint. Continue process-local observations with explicit
                # degraded persistence. Operator review required before restore.
                write_enabled = False
                self._set_status("CHECKPOINT_UNAVAILABLE", type(exc).__name__)

            next_write = 0.0
            dirty = False
            last_eval = {}
            last_drops = {"NIFTY": 0, "BANKNIFTY": 0}
            failed_batches = {"NIFTY": 0, "BANKNIFTY": 0}
            while not self._stop.is_set() or not self._queue.empty():
                try:
                    item = self._queue.get(timeout=0.2)
                except Empty:
                    item = None
                if item is not None:
                    symbol, rows, window, now_ns, drops, roster_complete = item
                    gap = max(0, drops-last_drops[symbol]) + failed_batches[symbol]
                    last_drops[symbol] = drops
                    try:
                        if now_ns < last_eval.get(symbol, 0):
                            raise ValueError("out-of-order advisory evaluation")
                        last_eval[symbol] = now_ns
                        result = memory.observe(symbol, rows, window=window, now_ns=now_ns, roster_complete=roster_complete)
                        if result.get("status") == "OBSERVING":
                            if gap:
                                memory.mark_gap(symbol, gap)
                                result["coverage_gap_batches"] = memory.sessions[symbol].coverage_gap_batches
                                result["wall_migration_5m"] = {
                                    side: {"status": "OBSERVATION_GAP"} for side in ("CE", "PE")}
                            failed_batches[symbol] = 0
                            dirty = True
                            try:
                                result["quant_observation"] = quant.observe(
                                    symbol, rows, result, window=window, now_ns=now_ns, gap=bool(gap))
                            except Exception as exc:
                                # Quant research can never suppress valid OI
                                # memory or delay native signal publication.
                                quant.reset(symbol)
                                result["quant_observation"] = {
                                    "status": "UNAVAILABLE", "authorization": "OBSERVATION_ONLY",
                                    "error": type(exc).__name__}
                        else:
                            quant.reset(symbol)
                            failed_batches[symbol] = gap
                        result = {**result, "data_as_of_ns": now_ns}
                        with self._guard:
                            self._results[symbol] = result
                    except Exception as exc:
                        quant.reset(symbol)
                        failed_batches[symbol] = gap+1
                        with self._guard:
                            self._results[symbol] = {
                                "status": "UNAVAILABLE", "error": type(exc).__name__,
                                "session": window[0], "data_as_of_ns": now_ns, "contracts": [],
                                "authorization": "OBSERVATION_ONLY"}
                    finally:
                        with self._guard:
                            self._processed += 1
                        self._queue.task_done()
                if write_enabled and dirty and monotonic() >= next_write:
                    dirty = not self._checkpoint(memory)
                    next_write = monotonic() + (self._interval if not dirty else max(5.0, self._interval))
            if write_enabled and dirty:
                self._checkpoint(memory)
        except Exception as exc:
            self._set_status("UNAVAILABLE", type(exc).__name__)
        finally:
            if lease is not None:
                os.close(lease)
            # Keep the last error visible after shutdown.
            with self._guard:
                if self._status == "READY":
                    self._status = "STOPPED"

    def _checkpoint(self, memory: OISessionMemory) -> bool:
        try:
            _write_checkpoint(self.path, memory.export_state())
        except Exception as exc:
            self._set_status("CHECKPOINT_WRITE_FAILED", type(exc).__name__)
            return False
        with self._guard:
            self._persisted = self._processed
            self._last_checkpoint_ns = self._clock_ns()
            self._status, self._error = "READY", None
        return True
