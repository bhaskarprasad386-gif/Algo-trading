"""Production composition helpers for one isolated Universal backtest run."""

from __future__ import annotations

from dataclasses import dataclass
import pickle
from pathlib import Path
from typing import Any

from .backtest_result import BacktestRunWriter
from .backtest_run import BacktestRunSpec
from .contracts import DataSourceProtocol, RunContext, StrategyProtocol
from .universal_engine import UniversalEventBacktestEngine


@dataclass
class UniversalRunResources:
    """Owned resources for one run; the caller closes the ledger when finished."""

    ledger: Any
    writer: BacktestRunWriter
    engine: UniversalEventBacktestEngine
    context: RunContext

    def close(self) -> None:
        self.ledger.close()


def create_universal_ledger(path: str | Path | None = None):
    """Create an isolated Universal result ledger from an explicit DB path."""
    if path is None:
        from app.core.config import settings

        path = settings.BACKTEST_RESULT_LEDGER_DB
    db_path = Path(path)
    if str(db_path) != ":memory:":
        db_path.parent.mkdir(parents=True, exist_ok=True)

    from .result_ledger import BacktestResultLedger

    return BacktestResultLedger(str(db_path))


def create_universal_run(
    spec: BacktestRunSpec,
    *,
    data_source: DataSourceProtocol,
    strategy: StrategyProtocol,
    ledger_path: str | Path | None = None,
    resume: bool = False,
    quantity: int = 1,
    risk_config=None,
    execution_config=None,
    retain_history: bool = False,
    checkpoint_every_events: int | None = None,
    adopt_created: bool = False,
) -> UniversalRunResources:
    """Compose ledger, writer, engine and immutable RunContext for one run."""
    if spec.initial_capital is None:
        raise ValueError("Universal durable runs require spec.initial_capital")
    ledger = create_universal_ledger(ledger_path)
    try:
        writer = BacktestRunWriter(ledger, spec, resume=resume, adopt_created=adopt_created)
        engine = UniversalEventBacktestEngine(
            float(spec.initial_capital),
            risk_config=risk_config,
            execution_config=execution_config,
            quantity=quantity,
            result_writer=writer,
            retain_history=retain_history,
            checkpoint_every_events=checkpoint_every_events,
            resume=resume,
        )
        context = RunContext(
            spec=spec,
            clock=engine.clock,
            data_source=data_source,
            strategy=strategy,
            execution=engine.execution,
            portfolio=engine.portfolio,
            result_writer=writer,
        )
        return UniversalRunResources(ledger, writer, engine, context)
    except Exception:
        ledger.close()
        raise


class UniversalRecoveryCoordinator:
    """Coordinate only explicitly confirmed worker-loss recovery."""

    def __init__(self, ledger_path: str | Path | None = None) -> None:
        self.ledger = create_universal_ledger(ledger_path)

    def mark_worker_lost(self, run_id: str, *, worker_loss_confirmed: bool = False) -> None:
        """Move RUNNING to RECOVERABLE only after external loss confirmation."""
        if not worker_loss_confirmed:
            raise ValueError("worker loss confirmation is required")
        self.ledger.mark_recoverable(run_id)

    def close(self) -> None:
        self.ledger.close()


def _run_universal_backtest_job(
    spec: BacktestRunSpec,
    data_source: DataSourceProtocol,
    strategy: StrategyProtocol,
    options: dict[str, Any],
):
    """Top-level pickleable process entry point; all ledger ownership stays in child."""
    return UniversalBacktestWorker().run(
        spec,
        data_source=data_source,
        strategy=strategy,
        **options,
    )


class UniversalBacktestWorker:
    """Execute one Universal run with explicit new-run or recovery ownership."""

    def submit_isolated(
        self,
        spec: BacktestRunSpec,
        *,
        data_source: DataSourceProtocol,
        strategy: StrategyProtocol,
        analytics_executor: Any,
        ledger_path: str | Path | None = None,
        resume: bool = False,
        quantity: int = 1,
        risk_config=None,
        execution_config=None,
        retain_history: bool = False,
        checkpoint_every_events: int | None = None,
        multi_leg: bool = False,
    ):
        """Admit an isolated backtest without blocking the submitting thread.

        The returned Future can be cancelled only while still queued. Once the
        process has started, cancellation is cooperative and is not promised.
        Run ownership remains enforced by BacktestRunWriter's atomic ledger claim.
        """
        if analytics_executor is None or not callable(getattr(analytics_executor, "submit", None)):
            raise ValueError("analytics_executor with submit() is required")
        options = {
            "ledger_path": str(ledger_path) if ledger_path is not None else None,
            "resume": resume,
            "quantity": quantity,
            "risk_config": risk_config,
            "execution_config": execution_config,
            "retain_history": retain_history,
            "checkpoint_every_events": checkpoint_every_events,
            "multi_leg": multi_leg,
        }
        try:
            pickle.dumps((spec, data_source, strategy, options))
        except Exception as exc:
            raise ValueError(
                "isolated backtest inputs must be pickleable; pass serializable "
                "data-source and strategy objects, not open handles or closures"
            ) from exc
        future = analytics_executor.submit(
            _run_universal_backtest_job, spec, data_source, strategy, options,
        )
        if future is None:
            raise RuntimeError("analytics process capacity is saturated; backtest was not submitted")
        return future

    def run_isolated(
        self,
        spec: BacktestRunSpec,
        *,
        data_source: DataSourceProtocol,
        strategy: StrategyProtocol,
        analytics_executor: Any,
        ledger_path: str | Path | None = None,
        resume: bool = False,
        quantity: int = 1,
        risk_config=None,
        execution_config=None,
        retain_history: bool = False,
        checkpoint_every_events: int | None = None,
        multi_leg: bool = False,
    ):
        """Synchronous convenience wrapper around submit_isolated()."""
        return self.submit_isolated(
            spec,
            data_source=data_source,
            strategy=strategy,
            analytics_executor=analytics_executor,
            ledger_path=ledger_path,
            resume=resume,
            quantity=quantity,
            risk_config=risk_config,
            execution_config=execution_config,
            retain_history=retain_history,
            checkpoint_every_events=checkpoint_every_events,
            multi_leg=multi_leg,
        ).result()

    def run(
        self,
        spec: BacktestRunSpec,
        *,
        data_source: DataSourceProtocol,
        strategy: StrategyProtocol,
        ledger_path: str | Path | None = None,
        resume: bool = False,
        quantity: int = 1,
        risk_config=None,
        execution_config=None,
        retain_history: bool = False,
        checkpoint_every_events: int | None = None,
        multi_leg: bool = False,
    ):
        resources = create_universal_run(
            spec,
            data_source=data_source,
            strategy=strategy,
            ledger_path=ledger_path,
            resume=resume,
            quantity=quantity,
            risk_config=risk_config,
            execution_config=execution_config,
            retain_history=retain_history,
            checkpoint_every_events=checkpoint_every_events,
            adopt_created=not resume,
        )
        try:
            if multi_leg:
                return resources.engine.run_multi_leg_context(resources.context)
            return resources.engine.run_context(resources.context)
        finally:
            resources.close()
