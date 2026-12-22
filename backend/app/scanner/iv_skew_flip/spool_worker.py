"""Opt-in durable IV spool drain: destination commit must precede spool ACK.

The destination writer is injected so this module cannot silently change live
sampler behaviour or Telegram delivery. Start it only after a reviewed rollout.
"""
from __future__ import annotations

from dataclasses import dataclass
import fcntl
import os
from threading import Event, Lock, Thread
from typing import Any, Callable

from .durable_spool import DurableIVSpool


@dataclass(frozen=True)
class DrainResult:
    attempted: int
    acknowledged: int


class IVSpoolDrain:
    def __init__(
        self,
        spool: DurableIVSpool,
        commit_batch: Callable[[list[dict[str, Any]]], None],
        *,
        batch_size: int = 512,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        self.spool = spool
        self.commit_batch = commit_batch
        self.batch_size = batch_size
        # Single owner per drain instance: prevent overlapping peek/commit/ACK.
        self._drain_lock = Lock()

    def drain_once(self) -> DrainResult:
        # A competing caller must not commit or acknowledge the same rows.
        # Deployment must still enforce one drain owner per spool database.
        if not self._drain_lock.acquire(blocking=False):
            raise RuntimeError("IV_SPOOL_DRAIN_ALREADY_RUNNING")
        try:
            # flock is advisory; all drain owners must use this implementation.
            # Use a stable sidecar path, never the SQLite database inode.
            lock_path = self.spool.path + ".drain.lock"
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise RuntimeError("IV_SPOOL_DRAIN_OWNER_BUSY") from exc
                return self._drain_owned()
            finally:
                os.close(fd)
        finally:
            self._drain_lock.release()

    def _drain_owned(self) -> DrainResult:
            rows = self.spool.peek(self.batch_size)
            if not rows:
                return DrainResult(0, 0)
            # Destination must commit idempotently before spool acknowledgement.
            self.commit_batch([{"identity": identity, "payload": payload}
                               for _, identity, payload in rows])
            acknowledged = self.spool.acknowledge([row_id for row_id, _, _ in rows])
            if acknowledged != len(rows):
                raise RuntimeError("IV_SPOOL_ACK_MISMATCH")
            return DrainResult(len(rows), acknowledged)


class IVSpoolWorker:
    def __init__(self, drain: IVSpoolDrain, *, idle_seconds: float = 0.2) -> None:
        if idle_seconds <= 0:
            raise ValueError("idle_seconds must be positive")
        self.drain = drain
        self.idle_seconds = idle_seconds
        self.stop_event = Event()
        self.thread: Thread | None = None
        self.last_error: str | None = None
        self.consecutive_failures = 0
        self.retry_delay_seconds = 0.0
        self.total_failures = 0
        self.total_successful_batches = 0
        self._lifecycle_lock = Lock()

    def start(self) -> None:
        with self._lifecycle_lock:
            if self.thread is not None and self.thread.is_alive():
                if self.stop_event.is_set():
                    raise RuntimeError("IV_SPOOL_WORKER_STOP_PENDING")
                return
            self.stop_event.clear()
            self.thread = Thread(
                target=self._run,
                name="iv-spool-drain",
                daemon=True,
            )
            self.thread.start()

    def _run(self) -> None:
        while not self.stop_event.is_set():
            try:
                result = self.drain.drain_once()
                self.last_error = None
                self.consecutive_failures = 0
                self.retry_delay_seconds = 0.0
                if result.attempted:
                    self.total_successful_batches += 1
                    continue
            except Exception as exc:
                self.last_error = type(exc).__name__
                self.consecutive_failures += 1
                self.total_failures += 1
                exponent = min(self.consecutive_failures - 1, 6)
                self.retry_delay_seconds = min(
                    self.idle_seconds * (2 ** exponent),
                    5.0,
                )
                self.stop_event.wait(self.retry_delay_seconds)
                continue
            self.stop_event.wait(self.idle_seconds)

    def stop(self, timeout: float = 5.0) -> bool:
        if timeout < 0:
            raise ValueError("timeout must be nonnegative")
        with self._lifecycle_lock:
            self.stop_event.set()
            thread = self.thread
        if thread is None:
            return True
        thread.join(timeout)
        return not thread.is_alive()
