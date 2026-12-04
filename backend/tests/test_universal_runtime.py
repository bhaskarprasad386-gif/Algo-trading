from __future__ import annotations

from concurrent.futures import Future

import pytest

from app.backtesting.universal_runtime import UniversalBacktestRuntime


class _EmptySource:
    def iter_events(self, *, start_ns=None, end_ns=None):
        return iter(())


def _no_op_strategy(_context):
    return None


class _FakeExecutor:
    def __init__(self):
        self.shutdown_calls = []
        self.closed = False

    def submit(self, function, *args, **kwargs):
        raise AssertionError("no job should be submitted in this lifecycle test")

    def snapshot(self):
        return {"status": "RUNNING", "isolation": "FAKE"}

    def shutdown(self, *, wait=True, cancel_futures=True):
        self.shutdown_calls.append((wait, cancel_futures))
        self.closed = True


def test_runtime_owns_manager_and_executor_lifecycle(tmp_path):
    executor = _FakeExecutor()
    runtime = UniversalBacktestRuntime(
        ledger_path=str(tmp_path / "universal.sqlite3"),
        executor=executor,
    )

    snapshot = runtime.snapshot()
    assert snapshot["enabled"] is True
    assert snapshot["executor"]["isolation"] == "FAKE"
    assert snapshot["manager"]["active_jobs"] == 0

    runtime.close()

    assert executor.closed is True
    assert executor.shutdown_calls == [(False, True)]
    assert runtime.snapshot()["enabled"] is False
    with pytest.raises(RuntimeError, match="manager is closed"):
        runtime.manager.submit(None, data_source=None, strategy=None)


def test_runtime_close_is_idempotent(tmp_path):
    executor = _FakeExecutor()
    runtime = UniversalBacktestRuntime(
        ledger_path=str(tmp_path / "universal.sqlite3"),
        executor=executor,
    )

    runtime.close()
    runtime.close()

    assert executor.shutdown_calls == [(False, True)]



class _FalseyExecutor(_FakeExecutor):
    def __bool__(self):
        return False


class _CancellingExecutor(_FakeExecutor):
    def __init__(self):
        super().__init__()
        self.future = Future()

    def submit(self, function, *args, **kwargs):
        return self.future

    def shutdown(self, *, wait=True, cancel_futures=True):
        super().shutdown(wait=wait, cancel_futures=cancel_futures)
        if cancel_futures:
            self.future.cancel()


def test_runtime_preserves_explicit_falsey_executor(tmp_path):
    executor = _FalseyExecutor()
    runtime = UniversalBacktestRuntime(
        ledger_path=str(tmp_path / "falsey.sqlite3"),
        executor=executor,
    )

    assert runtime.executor is executor
    runtime.close()
    assert executor.shutdown_calls == [(False, True)]


def test_runtime_shutdown_cancels_queued_jobs_and_persists_state(tmp_path):
    from app.backtesting.backtest_resolution import BacktestResolution
    from app.backtesting.backtest_run import BacktestRunSpec
    from app.backtesting.universal_factory import create_universal_ledger

    path = tmp_path / "shutdown-queued.sqlite3"
    executor = _CancellingExecutor()
    runtime = UniversalBacktestRuntime(ledger_path=str(path), executor=executor)
    spec = BacktestRunSpec(
        run_id="shutdown-queued",
        strategy_id="universal",
        strategy_version="v1",
        instrument="NSE:ABC",
        start_ns=1,
        end_ns=2,
        resolution=BacktestResolution("tick", "test", 1, 2),
        parameters={},
        data_watermarks={"NSE:ABC": 2},
        initial_capital=100_000.0,
    )

    submitted = runtime.manager.submit(spec, data_source=_EmptySource(), strategy=_no_op_strategy)
    assert submitted is executor.future
    drain = runtime.close()
    assert executor.future.cancelled() is True
    assert drain == {"tracked_jobs": 1, "completed_jobs": 1, "pending_jobs": 0}

    ledger = create_universal_ledger(path)
    try:
        assert ledger.run("shutdown-queued")["status"] == "CANCELLED"
    finally:
        ledger.close()



class _NonCancellingExecutor(_FakeExecutor):
    def __init__(self):
        super().__init__()
        self.future = Future()

    def submit(self, function, *args, **kwargs):
        return self.future

    def shutdown(self, *, wait=True, cancel_futures=True):
        self.shutdown_calls.append((wait, cancel_futures))
        self.closed = True


def test_runtime_shutdown_bounds_wait_for_running_job_and_retains_recovery(tmp_path):
    from app.backtesting.backtest_resolution import BacktestResolution
    from app.backtesting.backtest_run import BacktestRunSpec
    from app.backtesting.universal_factory import create_universal_ledger

    path = tmp_path / "shutdown-running.sqlite3"
    executor = _NonCancellingExecutor()
    runtime = UniversalBacktestRuntime(ledger_path=str(path), executor=executor)
    spec = BacktestRunSpec(
        run_id="shutdown-running",
        strategy_id="universal",
        strategy_version="v1",
        instrument="NSE:ABC",
        start_ns=1,
        end_ns=2,
        resolution=BacktestResolution("tick", "test", 1, 2),
        parameters={},
        data_watermarks={"NSE:ABC": 2},
        initial_capital=100_000.0,
    )
    runtime.manager.submit(spec, data_source=_EmptySource(), strategy=_no_op_strategy)

    ledger = create_universal_ledger(path)
    try:
        assert ledger.claim_run("shutdown-running") is True
    finally:
        ledger.close()

    drain = runtime.close(drain_timeout_seconds=0.01)
    assert drain == {"tracked_jobs": 1, "completed_jobs": 0, "pending_jobs": 1}
    executor.future.set_exception(RuntimeError("child exited after shutdown deadline"))

    ledger = create_universal_ledger(path)
    try:
        assert ledger.run("shutdown-running")["status"] == "RUNNING"
    finally:
        ledger.close()

    from app.backtesting.universal_factory import UniversalRecoveryCoordinator
    coordinator = UniversalRecoveryCoordinator(path)
    try:
        coordinator.mark_worker_lost(
            "shutdown-running",
            worker_loss_confirmed=True,
        )
        assert coordinator.ledger.run("shutdown-running")["status"] == "RECOVERABLE"
    finally:
        coordinator.close()



def test_runtime_rejects_invalid_drain_budget_before_shutdown(tmp_path):
    executor = _FakeExecutor()
    runtime = UniversalBacktestRuntime(
        ledger_path=str(tmp_path / "invalid-drain.sqlite3"),
        executor=executor,
    )

    with pytest.raises(ValueError, match="finite non-negative"):
        runtime.close(drain_timeout_seconds=float("nan"))

    assert executor.shutdown_calls == []
    assert runtime.snapshot()["enabled"] is True
