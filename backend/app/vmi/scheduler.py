"""Independent time-based best-effort VMI scheduler; no feed/recorder callbacks."""
from __future__ import annotations

import asyncio
from datetime import datetime
import time

from app.core.config import settings
from app.vmi.contracts import SupportedInstrument, SupportedTimeframe
from app.vmi.data_quality import IST, MARKET_OPEN_IST, MARKET_CLOSE_IST, SECOND_NS, TIMEFRAME_SECONDS
from app.vmi.worker import AutoVMIJob, VMIWorker, read_system_pressure

POLL_SECONDS = 5
FRESH_TICK_NS = 30 * SECOND_NS
# 2 symbols x (75 five-minute + 25 fifteen-minute intervals) <= 200/day,
# leaving headroom in the configured 250 requests/day provider quota.
AUTO_TIMEFRAMES = (SupportedTimeframe.M5, SupportedTimeframe.M15)


class VMIScheduler:
    def __init__(self, worker: VMIWorker, cache):
        self.worker, self.cache = worker, cache
        self._last_bucket = {}
        self.last_run_ns = None
        self.last_fresh_tick_ns = {}
        self.skip_reason = "NOT_STARTED"
        self.enqueued = 0
        self.deferred_under_pressure = 0
        self._task = None
        self._last_prune_ns = 0

    async def tick(self, now_ns: int | None = None):
        now = now_ns if now_ns is not None else time.time_ns()
        self.last_run_ns = now
        if not settings.VMI_ENABLED or not settings.VMI_AUTO_ENABLED:
            self.skip_reason = "DISABLED"
            return
        dt = datetime.fromtimestamp(now / SECOND_NS, tz=IST)
        if dt.weekday() >= 5 or not MARKET_OPEN_IST <= dt.time() < MARKET_CLOSE_IST:
            self.skip_reason = "MARKET_CLOSED"
            return
        pressure, _ = read_system_pressure(
            cpu_load_limit_ratio=settings.VMI_CPU_LOAD_LIMIT_RATIO,
            min_free_memory_mb=settings.VMI_MIN_FREE_MEMORY_MB,
        )
        if pressure:
            self.skip_reason = "SYSTEM_PRESSURE"
            self.deferred_under_pressure += 1
            return
        if now - self._last_prune_ns >= 3600 * SECOND_NS:
            await asyncio.to_thread(self.worker.store.prune_expired, now_ns=now)
            self._last_prune_ns = now
        latest = await asyncio.to_thread(self.cache.refresh, now)
        self.last_fresh_tick_ns = latest
        self.skip_reason = "NO_FRESH_TAPE"
        for instrument in SupportedInstrument:
            stamp = latest.get(instrument.value, 0)
            if not 0 <= now - stamp <= FRESH_TICK_NS:
                continue
            self.skip_reason = "WAITING_FOR_NEXT_CANDLE"
            for timeframe in AUTO_TIMEFRAMES:
                period = TIMEFRAME_SECONDS[timeframe.value] * SECOND_NS
                # Wait 10s for an exchange-aligned closed candle, not a timer
                # based on service start. No catch-up/replay or burst retries.
                close = ((now - 10 * SECOND_NS) // period) * period
                session_open = dt.replace(hour=9, minute=15, second=0, microsecond=0)
                session_open_ns = int(session_open.timestamp()) * SECOND_NS
                if close < session_open_ns + period or stamp < close:
                    continue
                key = (instrument, timeframe)
                if self._last_bucket.get(key, 0) >= close:
                    continue
                if self.worker.enqueue_auto(AutoVMIJob(instrument, timeframe, requested_at_ns=now)):
                    self._last_bucket[key] = close
                    self.enqueued += 1
                    self.skip_reason = "ENQUEUED"
                else:
                    self.skip_reason = "QUEUE_BUSY"

    async def _run(self):
        while True:
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.skip_reason = "SCHEDULER_ERROR:" + type(exc).__name__
            await asyncio.sleep(POLL_SECONDS)

    def start(self):
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="vmi-scheduler")

    async def stop(self):
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    def status(self):
        return {
            "scheduler_running": self._task is not None and not self._task.done(),
            "last_scheduler_run_ns": self.last_run_ns,
            "last_fresh_tick_ns": self.last_fresh_tick_ns,
            "scheduler_skip_reason": self.skip_reason,
            "scheduler_enqueued": self.enqueued,
            "scheduler_deferred_under_pressure": self.deferred_under_pressure,
            "data_source": "EXISTING_READ_ONLY_TAPE",
            "recorder_database_access": False,
            "automatic_timeframes": [tf.value for tf in AUTO_TIMEFRAMES],
        }
