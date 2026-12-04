from concurrent.futures import Future

import pytest

from app.backtesting.backtest_resolution import BacktestResolution
from app.backtesting.backtest_run import BacktestRunSpec
from app.backtesting.universal_factory import create_universal_ledger
from app.backtesting.universal_job_manager import UniversalBacktestJobManager


class EmptySource:
    def iter_events(self, *, start_ns=None, end_ns=None):
        return iter(())


def no_op_strategy(_context):
    return None


def make_spec(run_id):
    return BacktestRunSpec(
        run_id=run_id,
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


class DeferredExecutor:
    def __init__(self):
        self.futures = []

    def submit(self, *_args, **_kwargs):
        future = Future()
        self.futures.append(future)
        return future


def test_manager_persists_created_run_before_process_completion(tmp_path):
    path = tmp_path / "jobs.db"
    executor = DeferredExecutor()
    manager = UniversalBacktestJobManager(ledger_path=path, analytics_executor=executor)
    future = manager.submit(make_spec("queued-run"), data_source=EmptySource(), strategy=no_op_strategy)
    ledger = create_universal_ledger(path)
    try:
        assert ledger.run("queued-run")["status"] == "CREATED"
        assert manager.snapshot()["active_jobs"] == 1
        assert future is executor.futures[0]
    finally:
        ledger.close()
        manager.close()


def test_manager_cancels_only_queued_job_and_persists_cancelled(tmp_path):
    path = tmp_path / "cancel.db"
    manager = UniversalBacktestJobManager(ledger_path=path, analytics_executor=DeferredExecutor())
    manager.submit(make_spec("cancel-run"), data_source=EmptySource(), strategy=no_op_strategy)
    assert manager.cancel("cancel-run") is True
    ledger = create_universal_ledger(path)
    try:
        assert ledger.run("cancel-run")["status"] == "CANCELLED"
    finally:
        ledger.close()
        manager.close()


def test_manager_marks_confirmed_completed_worker_loss_recoverable(tmp_path):
    path = tmp_path / "lost.db"
    executor = DeferredExecutor()
    manager = UniversalBacktestJobManager(ledger_path=path, analytics_executor=executor)
    manager.submit(make_spec("lost-run"), data_source=EmptySource(), strategy=no_op_strategy)
    ledger = create_universal_ledger(path)
    try:
        assert ledger.claim_run("lost-run") is True
    finally:
        ledger.close()

    executor.futures[0].set_exception(RuntimeError("child process exited unexpectedly"))
    ledger = create_universal_ledger(path)
    try:
        assert ledger.run("lost-run")["status"] == "RECOVERABLE"
    finally:
        ledger.close()
        manager.close()


def test_manager_rejects_duplicate_and_nonrecoverable_resume(tmp_path):
    path = tmp_path / "guard.db"
    executor = DeferredExecutor()
    manager = UniversalBacktestJobManager(ledger_path=path, analytics_executor=executor)
    spec = make_spec("guard-run")
    manager.submit(spec, data_source=EmptySource(), strategy=no_op_strategy)
    with pytest.raises(ValueError, match="already active"):
        manager.submit(spec, data_source=EmptySource(), strategy=no_op_strategy)
    with pytest.raises(ValueError, match="RECOVERABLE"):
        manager.resume(spec, data_source=EmptySource(), strategy=no_op_strategy)
    manager.close()
