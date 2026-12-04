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


def test_manager_requires_explicit_confirmation_before_recovery(tmp_path):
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
        assert ledger.run("lost-run")["status"] == "RUNNING"
    finally:
        ledger.close()
    from app.backtesting.universal_factory import UniversalRecoveryCoordinator
    coordinator = UniversalRecoveryCoordinator(path)
    try:
        with pytest.raises(ValueError, match="worker loss confirmation"):
            coordinator.mark_worker_lost("lost-run")
        coordinator.mark_worker_lost("lost-run", worker_loss_confirmed=True)
        assert coordinator.ledger.run("lost-run")["status"] == "RECOVERABLE"
    finally:
        coordinator.close()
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



class ProcessIdentitySource:
    def __init__(self, pid_path):
        self.pid_path = str(pid_path)

    def iter_events(self, *, start_ns=None, end_ns=None):
        import os
        from pathlib import Path
        Path(self.pid_path).write_text(str(os.getpid()), encoding="utf-8")
        return iter(())


def test_manager_dispatches_backtest_to_child_and_reconciles_completion(tmp_path):
    import os
    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool

    ledger_path = tmp_path / "manager-process.db"
    pid_path = tmp_path / "manager-worker.pid"
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    manager = UniversalBacktestJobManager(
        ledger_path=ledger_path,
        analytics_executor=pool,
    )
    try:
        future = manager.submit(
            make_spec("manager-process-run"),
            data_source=ProcessIdentitySource(pid_path),
            strategy=no_op_strategy,
        )
        result = future.result(timeout=30)
        assert result.final_equity == pytest.approx(100_000.0)
        assert int(pid_path.read_text(encoding="utf-8")) != os.getpid()

        ledger = create_universal_ledger(ledger_path)
        try:
            assert ledger.run("manager-process-run")["status"] == "COMPLETED"
        finally:
            ledger.close()
        assert manager.snapshot()["active_jobs"] == 0
    finally:
        manager.close()
        pool.shutdown()



class ExitingSource:
    def iter_events(self, *, start_ns=None, end_ns=None):
        raise SystemExit("simulated isolated worker loss")


def test_manager_leaves_child_process_loss_for_explicit_recovery(tmp_path):
    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool

    ledger_path = tmp_path / "manager-worker-loss.db"
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    manager = UniversalBacktestJobManager(
        ledger_path=ledger_path,
        analytics_executor=pool,
    )
    try:
        future = manager.submit(
            make_spec("manager-worker-loss"),
            data_source=ExitingSource(),
            strategy=no_op_strategy,
        )
        with pytest.raises(BaseException):
            future.result(timeout=30)

        ledger = create_universal_ledger(ledger_path)
        try:
            assert ledger.run("manager-worker-loss")["status"] == "RUNNING"
        finally:
            ledger.close()

        from app.backtesting.universal_factory import UniversalRecoveryCoordinator
        coordinator = UniversalRecoveryCoordinator(ledger_path)
        try:
            coordinator.mark_worker_lost(
                "manager-worker-loss",
                worker_loss_confirmed=True,
            )
            assert coordinator.ledger.run("manager-worker-loss")["status"] == "RECOVERABLE"
        finally:
            coordinator.close()
    finally:
        manager.close()
        pool.shutdown(wait=True, cancel_futures=True)



def test_manager_wait_for_jobs_respects_bounded_timeout(tmp_path):
    executor = DeferredExecutor()
    manager = UniversalBacktestJobManager(
        ledger_path=tmp_path / "bounded-wait.db",
        analytics_executor=executor,
    )
    try:
        manager.submit(
            make_spec("bounded-wait-run"),
            data_source=EmptySource(),
            strategy=no_op_strategy,
        )
        assert manager.wait_for_jobs(0) == {
            "tracked_jobs": 1,
            "completed_jobs": 0,
            "pending_jobs": 1,
        }
        executor.futures[0].cancel()
        assert manager.wait_for_jobs(0.1) == {
            "tracked_jobs": 1,
            "completed_jobs": 1,
            "pending_jobs": 0,
        }
    finally:
        manager.close()



def test_concurrent_resume_loser_does_not_recover_winning_manager_run(tmp_path):
    path = tmp_path / "concurrent-resume.db"
    executor = DeferredExecutor()
    first = UniversalBacktestJobManager(ledger_path=path, analytics_executor=executor)
    second = UniversalBacktestJobManager(ledger_path=path, analytics_executor=executor)
    spec = make_spec("concurrent-resume-run")

    ledger = create_universal_ledger(path)
    try:
        ledger.create_run(spec.run_id, spec.provenance)
        assert ledger.claim_run(spec.run_id) is True
        ledger.mark_recoverable(spec.run_id)
    finally:
        ledger.close()

    try:
        winner_future = first.resume(
            spec,
            data_source=EmptySource(),
            strategy=no_op_strategy,
        )
        contender_future = second.resume(
            spec,
            data_source=EmptySource(),
            strategy=no_op_strategy,
        )
        assert len(executor.futures) == 2

        # The first child atomically claims RECOVERABLE -> RUNNING.
        ledger = create_universal_ledger(path)
        try:
            assert ledger.claim_recoverable(spec.run_id) is True
        finally:
            ledger.close()

        # The losing child's claim fails. Its completed Future must not mutate
        # the durable RUNNING state owned by the winner.
        contender_future.set_exception(ValueError("run is not recoverable"))
        ledger = create_universal_ledger(path)
        try:
            assert ledger.run(spec.run_id)["status"] == "RUNNING"
        finally:
            ledger.close()

        winner_future.set_result(None)
    finally:
        first.close()
        second.close()
