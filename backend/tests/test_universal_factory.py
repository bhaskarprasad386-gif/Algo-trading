from pathlib import Path

import pytest

from app.backtesting.backtest_resolution import BacktestResolution
from app.backtesting.engine import EventSignal
from app.backtesting.backtest_run import BacktestRunSpec
from app.backtesting.universal_factory import create_universal_ledger, create_universal_run


class DummySource:
    def iter_events(self, *, start_ns=None, end_ns=None):
        return iter(())


def strategy(_context):
    return None


def make_spec(capital=100_000.0):
    return BacktestRunSpec(
        run_id="factory-run",
        strategy_id="universal",
        strategy_version="v1",
        instrument="NSE:ABC",
        start_ns=1,
        end_ns=2,
        resolution=BacktestResolution("tick", "test", 1, 2),
        parameters={},
        data_watermarks={"NSE:ABC": 2},
        initial_capital=capital,
    )


def test_create_universal_ledger_creates_parent_directory(tmp_path):
    path = tmp_path / "nested" / "results.db"
    ledger = create_universal_ledger(path)
    try:
        assert path.exists()
        assert ledger.connection is not None
    finally:
        ledger.close()


def test_create_universal_run_binds_one_ledger_writer_engine_and_context(tmp_path):
    resources = create_universal_run(
        make_spec(),
        data_source=DummySource(),
        strategy=strategy,
        ledger_path=tmp_path / "results.db",
    )
    try:
        assert resources.writer.ledger is resources.ledger
        assert resources.engine.result_writer is resources.writer
        assert resources.context.result_writer is resources.writer
        assert resources.context.execution is resources.engine.execution
        assert resources.context.portfolio is resources.engine.portfolio
        assert resources.context.clock is resources.engine.clock
    finally:
        resources.close()


def test_create_universal_run_requires_initial_capital():
    spec = BacktestRunSpec(
        run_id="factory-no-capital",
        strategy_id="universal",
        strategy_version="v1",
        instrument="NSE:ABC",
        start_ns=1,
        end_ns=2,
        resolution=BacktestResolution("tick", "test", 1, 2),
    )
    with pytest.raises(ValueError, match="initial_capital"):
        create_universal_run(spec, data_source=DummySource(), strategy=strategy)



def test_create_universal_run_closes_ledger_when_engine_creation_fails(tmp_path):
    path = tmp_path / "cleanup" / "results.db"
    spec = make_spec()
    with pytest.raises(ValueError, match="quantity"):
        create_universal_run(
            spec,
            data_source=DummySource(),
            strategy=strategy,
            ledger_path=path,
            quantity=0,
        )
    assert path.exists()


def test_universal_worker_claims_and_completes_new_run(tmp_path):
    from app.backtesting.universal_factory import UniversalBacktestWorker

    resources = create_universal_run(
        make_spec(),
        data_source=DummySource(),
        strategy=strategy,
        ledger_path=tmp_path / "results.db",
    )
    resources.close()

    result = UniversalBacktestWorker().run(
        make_spec(),
        data_source=DummySource(),
        strategy=strategy,
        ledger_path=tmp_path / "results.db",
    )
    assert result.final_equity == pytest.approx(100_000.0)

    ledger = create_universal_ledger(tmp_path / "results.db")
    try:
        assert ledger.run("factory-run")["status"] == "COMPLETED"
    finally:
        ledger.close()


def test_universal_worker_records_failure_and_closes_resources(tmp_path):
    from app.backtesting.universal_factory import UniversalBacktestWorker

    class FailingSource:
        def iter_events(self, *, start_ns=None, end_ns=None):
            raise RuntimeError("source failure")
            yield

    with pytest.raises(RuntimeError, match="source failure"):
        UniversalBacktestWorker().run(
            make_spec(),
            data_source=FailingSource(),
            strategy=strategy,
            ledger_path=tmp_path / "failed" / "results.db",
        )

    ledger = create_universal_ledger(tmp_path / "failed" / "results.db")
    try:
        assert ledger.run("factory-run")["status"] == "FAILED"
    finally:
        ledger.close()


def test_universal_worker_does_not_duplicate_engine_failure_record(tmp_path):
    from app.backtesting.universal_factory import UniversalBacktestWorker

    class FailingSource:
        def iter_events(self, *, start_ns=None, end_ns=None):
            raise RuntimeError("source failure")
            yield

    with pytest.raises(RuntimeError, match="source failure"):
        UniversalBacktestWorker().run(
            make_spec(),
            data_source=FailingSource(),
            strategy=strategy,
            ledger_path=tmp_path / "duplicate-failure" / "results.db",
        )

    ledger = create_universal_ledger(tmp_path / "duplicate-failure" / "results.db")
    try:
        assert ledger.run("factory-run")["status"] == "FAILED"
        rows = ledger.events("factory-run", limit=20)
        assert sum(row["event_type"] == "RUN_FAILED" for row in rows) == 1
    finally:
        ledger.close()

def test_universal_writer_resume_requires_recoverable_run(tmp_path):
    from app.backtesting.backtest_result import BacktestRunWriter

    path = tmp_path / "terminal-resume.db"
    ledger = create_universal_ledger(path)
    try:
        spec = make_spec()
        ledger.create_run(spec.run_id, spec.provenance)
        for status in ("CREATED", "RUNNING", "FAILED", "CANCELLED"):
            ledger.set_status(spec.run_id, status)
            with pytest.raises(ValueError, match="RECOVERABLE"):
                BacktestRunWriter(ledger, spec, resume=True)
            if status != "CANCELLED":
                ledger.set_status(spec.run_id, "CANCELLED")
        ledger.set_status(spec.run_id, "RECOVERABLE")
        writer = BacktestRunWriter(ledger, spec, resume=True)
        assert writer.spec.run_id == spec.run_id
    finally:
        ledger.close()


def test_universal_worker_reclaims_recoverable_checkpoint_and_resumes_without_duplicates(tmp_path):
    from app.backtesting.historical_catalog import HistoricalRecord
    from app.backtesting.universal_factory import UniversalBacktestWorker

    events = (
        HistoricalRecord("test", "AAA", "tick", 1, {"price": 100.0}, 1),
        HistoricalRecord("test", "AAA", "tick", 2, {"price": 110.0}, 2),
    )

    def make_source(interrupt=False):
        class Source:
            def iter_events(self, *, start_ns=None, end_ns=None):
                for index, event in enumerate(events):
                    yield event
                    if interrupt and index == 0:
                        raise SystemExit("simulated worker interruption")
        return Source()

    def strategy(context):
        return EventSignal("BUY" if context.timestamp_ns == 1 else "SELL")

    def spec(run_id):
        return BacktestRunSpec(
            run_id=run_id,
            strategy_id="universal",
            strategy_version="v1",
            instrument="AAA",
            start_ns=1,
            end_ns=2,
            resolution=BacktestResolution("tick", "historical", 1, 2),
            parameters={},
            data_watermarks={"AAA": 2},
            initial_capital=100_000.0,
        )

    reference = UniversalBacktestWorker().run(
        spec("worker-reference"),
        data_source=make_source(),
        strategy=strategy,
        ledger_path=tmp_path / "reference.db",
        checkpoint_every_events=1,
    )

    with pytest.raises(SystemExit, match="simulated worker interruption"):
        UniversalBacktestWorker().run(
            spec("worker-recovery"),
            data_source=make_source(interrupt=True),
            strategy=strategy,
            ledger_path=tmp_path / "recovery.db",
            checkpoint_every_events=1,
        )

    ledger = create_universal_ledger(tmp_path / "recovery.db")
    try:
        assert ledger.run("worker-recovery")["status"] == "RUNNING"
        from app.backtesting.checkpoint import CheckpointStore
        checkpoint = CheckpointStore(ledger.connection).load("worker-recovery")
        assert checkpoint is not None
        assert checkpoint.processed_events == 1
        assert checkpoint.state["source_event_identity"] == {
            "timestamp_ns": 1,
            "source": "test",
            "instrument": "AAA",
            "timeframe": "tick",
            "sequence": 1,
        }
        ledger.mark_recoverable("worker-recovery")
    finally:
        ledger.close()

    resumed = UniversalBacktestWorker().run(
        spec("worker-recovery"),
        data_source=make_source(),
        strategy=strategy,
        ledger_path=tmp_path / "recovery.db",
        resume=True,
        checkpoint_every_events=1,
    )

    assert resumed.final_equity == pytest.approx(reference.final_equity)
    assert resumed.realized_pnl == pytest.approx(reference.realized_pnl)
    assert resumed.unrealized_pnl == pytest.approx(reference.unrealized_pnl)
    assert resumed.net_pnl == pytest.approx(reference.net_pnl)
    assert resumed.total_return == pytest.approx(reference.total_return)
    assert resumed.fill_count == reference.fill_count

    reference_ledger = create_universal_ledger(tmp_path / "reference.db")
    recovery_ledger = create_universal_ledger(tmp_path / "recovery.db")
    try:
        assert recovery_ledger.run("worker-recovery")["status"] == "COMPLETED"
        ref_events = reference_ledger.events("worker-reference", limit=100)
        recovery_events = recovery_ledger.events("worker-recovery", limit=100)
        assert [(row["event_type"], row["timestamp_ns"]) for row in recovery_events] == [
            (row["event_type"], row["timestamp_ns"]) for row in ref_events
        ]
        ref_fills = reference_ledger.fills("worker-reference", limit=100)
        recovery_fills = recovery_ledger.fills("worker-recovery", limit=100)
        assert [(row["order_id"], row["sequence"], row["quantity"], row["price"]) for row in recovery_fills] == [
            (row["order_id"], row["sequence"], row["quantity"], row["price"]) for row in ref_fills
        ]
        assert recovery_ledger.count_events("worker-recovery") == reference_ledger.count_events("worker-reference")
        assert recovery_ledger.count_fills("worker-recovery") == reference_ledger.count_fills("worker-reference")
        assert recovery_ledger.count_trades("worker-recovery") == reference_ledger.count_trades("worker-reference")
        assert recovery_ledger.count_equity("worker-recovery") == reference_ledger.count_equity("worker-reference")
    finally:
        reference_ledger.close()
        recovery_ledger.close()

def test_universal_recovery_coordinator_requires_explicit_loss_confirmation(tmp_path):
    from app.backtesting.universal_factory import UniversalRecoveryCoordinator

    ledger = create_universal_ledger(tmp_path / "recovery.db")
    try:
        ledger.create_run("recover-me", {"strategy_id": "universal"})
        assert ledger.claim_run("recover-me") is True
    finally:
        ledger.close()

    coordinator = UniversalRecoveryCoordinator(tmp_path / "recovery.db")
    try:
        with pytest.raises(ValueError, match="worker loss confirmation"):
            coordinator.mark_worker_lost("recover-me")
        assert coordinator.ledger.run("recover-me")["status"] == "RUNNING"

        coordinator.mark_worker_lost("recover-me", worker_loss_confirmed=True)
        assert coordinator.ledger.run("recover-me")["status"] == "RECOVERABLE"

        with pytest.raises(ValueError, match="not RUNNING"):
            coordinator.mark_worker_lost("recover-me", worker_loss_confirmed=True)
    finally:
        coordinator.close()


def test_universal_recovery_coordinator_cannot_recover_non_running_run(tmp_path):
    from app.backtesting.universal_factory import UniversalRecoveryCoordinator

    ledger = create_universal_ledger(tmp_path / "terminal.db")
    try:
        ledger.create_run("terminal-run", {"strategy_id": "universal"})
        ledger.set_status("terminal-run", "COMPLETED")
    finally:
        ledger.close()

    coordinator = UniversalRecoveryCoordinator(tmp_path / "terminal.db")
    try:
        with pytest.raises(ValueError, match="not RUNNING"):
            coordinator.mark_worker_lost("terminal-run", worker_loss_confirmed=True)
        assert coordinator.ledger.run("terminal-run")["status"] == "COMPLETED"
    finally:
        coordinator.close()


def test_universal_recovery_coordinator_allows_only_one_recovery_transition(tmp_path):
    from app.backtesting.universal_factory import UniversalRecoveryCoordinator

    path = tmp_path / "race.db"
    ledger = create_universal_ledger(path)
    try:
        ledger.create_run("race-run", {"strategy_id": "universal"})
        assert ledger.claim_run("race-run") is True
    finally:
        ledger.close()

    first = UniversalRecoveryCoordinator(path)
    second = UniversalRecoveryCoordinator(path)
    try:
        first.mark_worker_lost("race-run", worker_loss_confirmed=True)
        with pytest.raises(ValueError, match="not RUNNING"):
            second.mark_worker_lost("race-run", worker_loss_confirmed=True)
        assert first.ledger.run("race-run")["status"] == "RECOVERABLE"
        assert second.ledger.run("race-run")["status"] == "RECOVERABLE"
    finally:
        second.close()
        first.close()


class ProcessIdentitySource:
    def __init__(self, pid_path):
        self.pid_path = str(pid_path)

    def iter_events(self, *, start_ns=None, end_ns=None):
        from os import getpid
        from pathlib import Path
        Path(self.pid_path).write_text(str(getpid()), encoding="utf-8")
        return iter(())


def test_universal_worker_can_run_offline_backtest_in_bounded_child_process(tmp_path):
    import os
    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
    from app.backtesting.universal_factory import UniversalBacktestWorker

    pid_path = tmp_path / "worker.pid"
    ledger_path = tmp_path / "isolated.db"
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        result = UniversalBacktestWorker().run_isolated(
            make_spec(),
            data_source=ProcessIdentitySource(pid_path),
            strategy=strategy,
            analytics_executor=pool,
            ledger_path=ledger_path,
        )
        assert result.final_equity == pytest.approx(100_000.0)
        assert int(pid_path.read_text(encoding="utf-8")) != os.getpid()
        ledger = create_universal_ledger(ledger_path)
        try:
            assert ledger.run("factory-run")["status"] == "COMPLETED"
        finally:
            ledger.close()
    finally:
        pool.shutdown()


def test_universal_worker_rejects_non_pickleable_isolated_inputs(tmp_path):
    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
    from app.backtesting.universal_factory import UniversalBacktestWorker

    class NonPickleableSource:
        def __init__(self):
            self.callback = lambda: None

        def iter_events(self, *, start_ns=None, end_ns=None):
            return iter(())

    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        with pytest.raises(ValueError, match="must be pickleable"):
            UniversalBacktestWorker().run_isolated(
                make_spec(),
                data_source=NonPickleableSource(),
                strategy=strategy,
                analytics_executor=pool,
                ledger_path=tmp_path / "not-created.db",
            )
        assert pool.snapshot()["submitted"] == 0
    finally:
        pool.shutdown()


def test_universal_worker_supports_nonblocking_isolated_submission(tmp_path):
    import os
    from concurrent.futures import Future
    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
    from app.backtesting.universal_factory import UniversalBacktestWorker

    pid_path = tmp_path / "async-worker.pid"
    ledger_path = tmp_path / "async-isolated.db"
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        future = UniversalBacktestWorker().submit_isolated(
            make_spec(),
            data_source=ProcessIdentitySource(pid_path),
            strategy=strategy,
            analytics_executor=pool,
            ledger_path=ledger_path,
        )
        assert isinstance(future, Future)
        result = future.result(timeout=30)
        assert result.final_equity == pytest.approx(100_000.0)
        assert int(pid_path.read_text(encoding="utf-8")) != os.getpid()
        ledger = create_universal_ledger(ledger_path)
        try:
            assert ledger.run("factory-run")["status"] == "COMPLETED"
        finally:
            ledger.close()
    finally:
        pool.shutdown()
