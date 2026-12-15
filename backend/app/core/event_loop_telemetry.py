"""Bounded asyncio event-loop lag monitor."""
from __future__ import annotations

import asyncio
from collections import Counter, deque
import time
import threading
import json
import os
import sys
import math
from typing import Any


class EventLoopLagMonitor:
    BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5)
    BUCKET_LABELS = tuple(f"le_{bound:g}s" for bound in BUCKETS) + ("gt_0.5s",)
    RECENT_WINDOW_SECONDS = 60.0
    RECENT_CAPACITY = 2048

    def __init__(self, interval_seconds: float = 1.0, *,
                 watchdog_timeout_seconds: float = 5.0,
                 watchdog_poll_seconds: float = 0.5,
                 watchdog_report_interval_seconds: float = 30.0) -> None:
        values = (interval_seconds, watchdog_timeout_seconds, watchdog_poll_seconds,
                  watchdog_report_interval_seconds)
        if any(not math.isfinite(value) or value <= 0 for value in values):
            raise ValueError("event-loop monitor intervals must be finite and positive")
        if watchdog_timeout_seconds <= interval_seconds:
            raise ValueError("watchdog timeout must exceed heartbeat interval")
        self.interval_seconds = float(interval_seconds)
        self._watchdog_timeout = float(watchdog_timeout_seconds)
        self._watchdog_poll = float(watchdog_poll_seconds)
        self._watchdog_report_interval = float(watchdog_report_interval_seconds)
        self._watchdog_thread: threading.Thread | None = None
        self._watchdog_stop: threading.Event | None = None
        # Immutable publication, single writer per field under CPython. Never
        # acquire the histogram lock from the watchdog: it may be held by the
        # stalled event-loop thread itself.
        self._heartbeat: tuple[int, float] | None = None
        self._watchdog_state = (0, None, None)  # episodes, last stall age, report time
        self._watchdog_stalled = False
        self._counts: Counter[str] = Counter()
        self._samples = 0
        self._total_lag = 0.0
        self._max_lag = 0.0
        self._last_lag = 0.0
        self._missed_deadlines = 0
        self._recent = deque(maxlen=self.RECENT_CAPACITY)
        self._started_at = time.time()
        self._lock = threading.Lock()

    def observe(self, lag_seconds: float, *, missed_deadlines: int = 0) -> None:
        lag = max(0.0, float(lag_seconds))
        bucket = next((f"le_{bound:g}s" for bound in self.BUCKETS if lag <= bound), "gt_0.5s")
        sampled_at = time.monotonic()
        with self._lock:
            self._counts[bucket] += 1
            self._samples += 1
            self._total_lag += lag
            self._max_lag = max(self._max_lag, lag)
            self._last_lag = lag
            self._missed_deadlines += missed_deadlines
            self._recent.append((sampled_at, lag, bucket, missed_deadlines))
            cutoff = sampled_at - self.RECENT_WINDOW_SECONDS
            while self._recent and self._recent[0][0] < cutoff:
                self._recent.popleft()

    @staticmethod
    def _stack_locations(thread_ident: int) -> list[dict[str, Any]]:
        # Never inspect locals, arguments, source lines or full paths: they
        # may contain broker credentials or operator-specific paths.
        locations = []
        frame = sys._current_frames().get(thread_ident)
        for _ in range(16):
            if frame is None:
                break
            locations.append({
                "file": os.path.basename(frame.f_code.co_filename)[:100],
                "line": frame.f_lineno,
                "function": frame.f_code.co_name[:100],
            })
            frame = frame.f_back
        return locations

    @staticmethod
    def _write_watchdog_event(event: dict[str, Any]) -> None:
        # Do not call loguru, runtime diagnostics, SQLite or network code from
        # the watchdog; those locks could be the very cause of the hang.
        # The independent systemd-journal collector already recognizes this
        # severity marker. Bound the line and keep the stack innermost-first.
        event = dict(event)
        stack = list(event.get("stack", []))
        event["stack"] = stack
        while True:
            raw = (" | ERROR | event_loop_watchdog | " +
                   json.dumps(event, ensure_ascii=True, separators=(",", ":")) + "\n").encode("ascii")
            if len(raw) <= 4000 or not stack:
                break
            stack.pop()
        try:
            os.write(2, raw)
        except OSError:
            # No recursive logging or replacement writer thread on failure.
            pass

    def _watchdog_loop(self, stop: threading.Event) -> None:
        last_report = float("-inf")
        stalled = False
        while not stop.wait(self._watchdog_poll):
            heartbeat = self._heartbeat
            if heartbeat is None:
                continue
            ident, beat_at = heartbeat
            now = time.monotonic()
            age = max(0.0, now - beat_at)
            if age < self._watchdog_timeout:
                stalled = False
                self._watchdog_stalled = False
                continue
            if stalled:
                continue
            stalled = True
            self._watchdog_stalled = True
            episodes, _, previous_report = self._watchdog_state
            should_report = now - last_report >= self._watchdog_report_interval
            self._watchdog_state = (episodes + 1, round(age, 3),
                                    time.time() if should_report else previous_report)
            if should_report:
                last_report = now
                self._write_watchdog_event({
                    "event": "EVENT_LOOP_HEARTBEAT_TIMEOUT",
                    "age_seconds": round(age, 3),
                    "thread_ident": ident,
                    "stack": self._stack_locations(ident),
                })

    async def run(self) -> None:
        # A cancelled previous lifespan may still be flushing its final log.
        # Do not create another watchdog until its sole worker has exited.
        if self._watchdog_thread is not None and self._watchdog_thread.is_alive():
            raise RuntimeError("event-loop watchdog already owns a worker")
        loop = asyncio.get_running_loop()
        stop = threading.Event()
        self._watchdog_stop = stop
        self._heartbeat = (threading.get_ident(), time.monotonic())
        self._watchdog_stalled = False
        self._watchdog_thread = threading.Thread(
            target=self._watchdog_loop, args=(stop,),
            name="asgi-event-loop-watchdog", daemon=True,
        )
        try:
            self._watchdog_thread.start()
            deadline = loop.time() + self.interval_seconds
            while True:
                await asyncio.sleep(max(0.0, deadline - loop.time()))
                now = loop.time()
                lag = max(0.0, now - deadline)
                # Do not fabricate catch-up observations after a stall. Count
                # the skipped sampling deadlines separately from measured lag.
                missed = int(lag / self.interval_seconds)
                self.observe(lag, missed_deadlines=missed)
                self._heartbeat = (threading.get_ident(), time.monotonic())
                deadline += self.interval_seconds
                if deadline <= now:
                    deadline = now + self.interval_seconds
        finally:
            stop.set()
            self._heartbeat = None
            self._watchdog_stalled = False
            # No join on ASGI: stderr or the OS may be slow. The single daemon
            # worker is stopped by the event or by process exit.

    @classmethod
    def _percentile_bucket(cls, counts, samples: int, percentile: float) -> str | None:
        if not samples:
            return None
        target = math.ceil(samples * percentile)
        cumulative = 0
        for label in cls.BUCKET_LABELS:
            cumulative += counts.get(label, 0)
            if cumulative >= target:
                return label
        return None

    def snapshot(self) -> dict[str, Any]:
        # Histogram is bounded to seven fixed buckets; p95 is an upper-bound
        # estimate from the first bucket crossing the 95th percentile.
        with self._lock:
            samples = self._samples
            counts = dict(self._counts)
            total_lag = self._total_lag
            max_lag = self._max_lag
            last_lag = self._last_lag
            missed_deadlines = self._missed_deadlines
            recent = tuple(self._recent)
        cutoff = time.monotonic() - self.RECENT_WINDOW_SECONDS
        recent = tuple(item for item in recent if item[0] >= cutoff)
        recent_counts = Counter(item[2] for item in recent)
        return_recent = {
            "window_seconds": self.RECENT_WINDOW_SECONDS,
            "sample_count": len(recent),
            "sample_span_seconds": round(recent[-1][0] - recent[0][0], 3) if recent else None,
            "capacity": self.RECENT_CAPACITY,
            "average_lag_seconds": round(sum(item[1] for item in recent) / len(recent), 4) if recent else None,
            "max_lag_seconds": round(max(item[1] for item in recent), 4) if recent else None,
            "p95_lag_bucket": self._percentile_bucket(recent_counts, len(recent), .95),
            "p99_lag_bucket": self._percentile_bucket(recent_counts, len(recent), .99),
            "missed_deadlines": sum(item[3] for item in recent),
            "lag_buckets": dict(recent_counts),
        }
        heartbeat = self._heartbeat
        episodes, last_stall_age, last_report_at = self._watchdog_state
        return {
            "watchdog": {
                "worker_alive": bool(self._watchdog_thread and self._watchdog_thread.is_alive()),
                "heartbeat_age_seconds": round(max(0.0, time.monotonic() - heartbeat[1]), 3) if heartbeat else None,
                "timeout_seconds": self._watchdog_timeout,
                "stalled": self._watchdog_stalled,
                "stall_episodes": episodes,
                "last_stall_age_seconds": last_stall_age,
                "last_report_at_epoch_seconds": last_report_at,
            },
            "sample_interval_seconds": self.interval_seconds,
            "sample_count": samples,
            "last_lag_seconds": round(last_lag, 4) if samples else None,
            "average_lag_seconds": round(total_lag / samples, 4) if samples else None,
            "max_lag_seconds": round(max_lag, 4) if samples else None,
            "p95_lag_bucket": self._percentile_bucket(counts, samples, .95),
            "p99_lag_bucket": self._percentile_bucket(counts, samples, .99),
            "missed_deadlines": missed_deadlines,
            "recent": return_recent,
            "lag_buckets": counts,
            "started_at_epoch_seconds": self._started_at,
        }
