"""Durable admission and worker-outcome coordination for isolated backtests.

This manager is opt-in. It owns no live-feed resources and never runs analytics
inside the ASGI or broker callback thread.
"""
from __future__ import annotations

from concurrent.futures import Future
from pathlib import Path
from threading import RLock
from typing import Any

from .backtest_run import BacktestRunSpec
from .universal_factory import UniversalBacktestWorker, create_universal_ledger


class UniversalBacktestJobManager:
    """Persist run admission before dispatch and reconcile completed futures."""

    def __init__(self, *, ledger_path: str | Path, analytics_executor: Any) -> None:
        if analytics_executor is None or not callable(getattr(analytics_executor, "submit", None)):
            raise ValueError("analytics_executor with submit() is required")
        self.ledger_path = str(ledger_path)
        self.analytics_executor = analytics_executor
        self._lock = RLock()
        self._futures: dict[str, Future] = {}
        self._closed = False
        self._worker = UniversalBacktestWorker()

    def _ledger(self):
        return create_universal_ledger(self.ledger_path)

    def submit(
        self,
        spec: BacktestRunSpec,
        *,
        data_source,
        strategy,
        quantity: int = 1,
        risk_config=None,
        execution_config=None,
        retain_history: bool = False,
        checkpoint_every_events: int | None = None,
        multi_leg: bool = False,
    ) -> Future:
        """Create durable CREATED state before bounded process-pool admission."""
        with self._lock:
            if self._closed:
                raise RuntimeError("backtest job manager is closed")
            if spec.run_id in self._futures and not self._futures[spec.run_id].done():
                raise ValueError(f"backtest job is already active: {spec.run_id}")
            ledger = self._ledger()
            try:
                ledger.create_run(spec.run_id, spec.provenance)
            finally:
                ledger.close()
            try:
                future = self._worker.submit_isolated(
                    spec,
                    data_source=data_source,
                    strategy=strategy,
                    analytics_executor=self.analytics_executor,
                    ledger_path=self.ledger_path,
                    quantity=quantity,
                    risk_config=risk_config,
                    execution_config=execution_config,
                    retain_history=retain_history,
                    checkpoint_every_events=checkpoint_every_events,
                    multi_leg=multi_leg,
                )
            except Exception as exc:
                self._set_created_terminal(spec.run_id, "FAILED")
                raise
            self._futures[spec.run_id] = future
            future.add_done_callback(lambda completed, run_id=spec.run_id: self._reconcile(run_id, completed))
            return future

    def resume(
        self,
        spec: BacktestRunSpec,
        *,
        data_source,
        strategy,
        quantity: int = 1,
        risk_config=None,
        execution_config=None,
        retain_history: bool = False,
        checkpoint_every_events: int | None = None,
        multi_leg: bool = False,
    ) -> Future:
        """Dispatch only a run explicitly marked RECOVERABLE by a confirmed loss."""
        with self._lock:
            if self._closed:
                raise RuntimeError("backtest job manager is closed")
            active = self._futures.get(spec.run_id)
            if active is not None and not active.done():
                raise ValueError(f"backtest job is already active: {spec.run_id}")
            ledger = self._ledger()
            try:
                row = ledger.run(spec.run_id)
                if row["status"] != "RECOVERABLE":
                    raise ValueError("resume requires a RECOVERABLE run")
                if ledger.run_provenance(spec.run_id) != spec.provenance:
                    raise ValueError("resume provenance does not match existing run")
            finally:
                ledger.close()
            future = self._worker.submit_isolated(
                spec,
                data_source=data_source,
                strategy=strategy,
                analytics_executor=self.analytics_executor,
                ledger_path=self.ledger_path,
                resume=True,
                quantity=quantity,
                risk_config=risk_config,
                execution_config=execution_config,
                retain_history=retain_history,
                checkpoint_every_events=checkpoint_every_events,
                multi_leg=multi_leg,
            )
            self._futures[spec.run_id] = future
            future.add_done_callback(lambda completed, run_id=spec.run_id: self._reconcile(run_id, completed))
            return future

    def cancel(self, run_id: str) -> bool:
        """Cancel only queued work; running child processes are not force-killed."""
        with self._lock:
            future = self._futures.get(run_id)
            if future is None or not future.cancel():
                return False
            ledger = self._ledger()
            try:
                row = ledger.run(run_id)
                if row["status"] == "CREATED":
                    ledger.set_status(run_id, "CANCELLED")
            finally:
                ledger.close()
            return True

    def _set_created_terminal(self, run_id: str, status: str) -> None:
        ledger = self._ledger()
        try:
            row = ledger.run(run_id)
            if row["status"] == "CREATED":
                ledger.set_status(run_id, status)
        finally:
            ledger.close()

    def _reconcile(self, run_id: str, future: Future) -> None:
        """Persist cancellation; ambiguous worker failures require explicit loss confirmation.

        A Future exception alone does not prove this manager owned the durable
        RUNNING claim: another manager may have won a concurrent resume race.
        Recovery therefore remains the responsibility of
        UniversalRecoveryCoordinator after the process owner confirms loss.
        """
        ledger = self._ledger()
        try:
            row = ledger.run(run_id)
            if row["status"] == "CREATED":
                if future.cancelled():
                    ledger.set_status(run_id, "CANCELLED")
                elif future.exception() is not None:
                    # The Future is terminal, so no child can still claim this
                    # CREATED row. Fail it rather than leaving a permanently
                    # unresumable admission record. RUNNING rows remain fenced
                    # for explicit worker-loss confirmation.
                    ledger.set_status(run_id, "FAILED")
        except Exception:
            # Reconciliation must not mask the completed Future's own outcome.
            return
        finally:
            ledger.close()

    def wait_for_jobs(self, timeout_seconds: float) -> dict[str, Any]:
        """Wait at most timeout_seconds for currently tracked futures to finish."""
        import math
        from concurrent.futures import wait

        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)):
            raise ValueError("timeout_seconds must be a finite non-negative number")
        if not math.isfinite(float(timeout_seconds)) or timeout_seconds < 0:
            raise ValueError("timeout_seconds must be a finite non-negative number")
        with self._lock:
            futures = tuple(self._futures.values())
        if futures and timeout_seconds > 0:
            # concurrent.futures.wait() intentionally does not classify a
            # Future in the intermediate CANCELLED state as notified/done until
            # an executor worker calls set_running_or_notify_cancel(). A caller
            # may cancel a queued Future directly, so use Future.done() after
            # the bounded wait to report its actual terminal state.
            wait(futures, timeout=float(timeout_seconds))
        done = sum(future.done() for future in futures)
        return {
            "tracked_jobs": len(futures),
            "completed_jobs": done,
            "pending_jobs": len(futures) - done,
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "closed": self._closed,
                "tracked_jobs": len(self._futures),
                "active_jobs": sum(not future.done() for future in self._futures.values()),
                "queued_or_running_run_ids": sorted(
                    run_id for run_id, future in self._futures.items() if not future.done()
                ),
            }

    def close(self) -> None:
        """Stop accepting new jobs; executor lifecycle remains with its owner."""
        with self._lock:
            self._closed = True
