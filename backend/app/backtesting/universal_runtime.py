"""Application-owned lifecycle for opt-in isolated Universal backtest jobs.

This runtime is intentionally independent of broker feeds and scanner resources.
"""
from __future__ import annotations

import math
from typing import Any

from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
from .universal_job_manager import UniversalBacktestJobManager


class UniversalBacktestRuntime:
    """Own the bounded analytics executor and its durable job manager."""

    def __init__(
        self,
        *,
        ledger_path: str,
        max_workers: int = 1,
        max_pending: int = 2,
        executor: Any | None = None,
    ) -> None:
        self.executor = executor if executor is not None else BoundedAnalyticsProcessPool(
            max_workers=max_workers,
            max_pending=max_pending,
        )
        self.manager = UniversalBacktestJobManager(
            ledger_path=ledger_path,
            analytics_executor=self.executor,
        )
        self._closed = False

    def snapshot(self) -> dict[str, Any]:
        return {
            "enabled": not self._closed,
            "manager": self.manager.snapshot(),
            "executor": (
                self.executor.snapshot()
                if callable(getattr(self.executor, "snapshot", None))
                else {"status": "CUSTOM"}
            ),
        }

    def close(self, *, drain_timeout_seconds: float = 5.0) -> dict[str, Any]:
        """Close admission, cancel queued work, then wait within a fixed budget.

        Executor shutdown is requested with wait=False first, which cancels work
        that has not started. The manager then waits only up to the supplied
        budget for already-running child jobs. This method is called through
        asyncio.to_thread by the ASGI lifespan; it never blocks the event loop.
        Running jobs beyond the budget are not force-killed.
        """
        if isinstance(drain_timeout_seconds, bool) or not isinstance(drain_timeout_seconds, (int, float)) or not math.isfinite(float(drain_timeout_seconds)) or drain_timeout_seconds < 0:
            raise ValueError("drain_timeout_seconds must be a finite non-negative number")
        if self._closed:
            return self.manager.wait_for_jobs(0)
        self._closed = True
        self.manager.close()
        shutdown = getattr(self.executor, "shutdown", None)
        if callable(shutdown):
            shutdown(wait=False, cancel_futures=True)
        return self.manager.wait_for_jobs(drain_timeout_seconds)


__all__ = ["UniversalBacktestRuntime"]
