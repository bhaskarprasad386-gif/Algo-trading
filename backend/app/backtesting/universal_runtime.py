"""Application-owned lifecycle for opt-in isolated Universal backtest jobs.

This runtime is intentionally independent of broker feeds and scanner resources.
"""
from __future__ import annotations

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

    def close(self) -> None:
        """Close admission and request non-blocking executor shutdown.

        Running child jobs are not force-killed. The executor owner uses
        wait=False so application shutdown never blocks the ASGI event loop.
        """
        if self._closed:
            return
        self._closed = True
        self.manager.close()
        shutdown = getattr(self.executor, "shutdown", None)
        if callable(shutdown):
            shutdown(wait=False, cancel_futures=True)


__all__ = ["UniversalBacktestRuntime"]
