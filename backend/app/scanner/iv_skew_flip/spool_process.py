"""Independent live IV history materializer (no broker, replay or orders).

The producer commits to the private FULL-sync spool. This process owns
destination SQL and rolling-cache maintenance, never a scanner state lock.
"""
from __future__ import annotations

from multiprocessing import get_context
from pathlib import Path
from queue import Empty, Full
from time import monotonic, time_ns
from typing import Any

from .durable_spool import DurableIVSpool
from .spool_destination import commit_iv_spool_batch
from .spool_worker import IVSpoolDrain


def _prune(session_factory, symbol, cutoff_ns):
    from sqlalchemy import delete, select
    from app.models.iv_option_observation import IVOptionObservation
    from app.models.iv_spot_observation import IVSpotObservation

    limit = 4096
    with session_factory() as session:
        option_ids = select(IVOptionObservation.id).where(
            IVOptionObservation.underlying == symbol,
            IVOptionObservation.source_timestamp_ns < cutoff_ns,
        ).order_by(IVOptionObservation.source_timestamp_ns, IVOptionObservation.id).limit(limit)
        spot_times = select(IVSpotObservation.source_timestamp_ns).where(
            IVSpotObservation.underlying == symbol,
            IVSpotObservation.source_timestamp_ns < cutoff_ns,
        ).order_by(IVSpotObservation.source_timestamp_ns).limit(limit)
        has_options = session.execute(option_ids.limit(1)).first() is not None
        has_spots = session.execute(spot_times.limit(1)).first() is not None
        session.rollback()
        options = spots = 0
        if has_options:
            options = max(0, session.execute(delete(IVOptionObservation).where(
                IVOptionObservation.id.in_(option_ids),
            ).execution_options(synchronize_session=False)).rowcount or 0)
        if has_spots:
            spots = max(0, session.execute(delete(IVSpotObservation).where(
                IVSpotObservation.underlying == symbol,
                IVSpotObservation.source_timestamp_ns.in_(spot_times),
            ).execution_options(synchronize_session=False)).rowcount or 0)
        if has_options or has_spots:
            session.commit()
    return options, spots, options >= limit or spots >= limit


def _run(database, spool_path, max_pending, batch_size, symbol, history_seconds,
         stop, ready, status_queue):
    from sqlalchemy import create_engine, event
    from sqlalchemy.engine import URL
    from sqlalchemy.orm import sessionmaker

    # Spawn, not fork: no inherited application engine, pool or locks.
    engine = create_engine(URL.create("sqlite", database=database),
                           connect_args={"timeout": .5})
    @event.listens_for(engine, "connect")
    def configure(connection, _):
        connection.execute("PRAGMA journal_mode=WAL")
        # A destination ACK deletes the source spool row. NORMAL would allow
        # acknowledged rows to disappear after a power failure.
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA busy_timeout=500")

    state = {"last_error": None, "consecutive_failures": 0,
             "total_failures": 0, "total_successful_batches": 0,
             "destination_committed_rows": 0, "last_prune_error": None,
             "materialization_over_500ms_count": 0, "materialization_clock_invalid_count": 0,
             "max_materialization_ms": 0.0,
             "pruned_option_rows": 0, "pruned_spot_rows": 0,
             "retry_delay_seconds": 0.0}
    def publish():
        try:
            status_queue.put_nowait(dict(state))
        except Full:
            pass  # Telemetry can be coalesced; data never traverses this queue.

    try:
        factory = sessionmaker(bind=engine)
        spool = DurableIVSpool(spool_path, max_pending=max_pending)
        def commit(batch):
            commit_iv_spool_batch(factory, batch)
            committed_at = time_ns()
            for envelope in batch:
                age = committed_at - envelope["payload"]["sampled_at_ns"]
                if age < 0:
                    state["materialization_clock_invalid_count"] += 1
                else:
                    state["max_materialization_ms"] = max(
                        state["max_materialization_ms"], age / 1_000_000)
                    state["materialization_over_500ms_count"] += int(age > 500_000_000)

        drain = IVSpoolDrain(spool, commit, batch_size=batch_size)
        ready.set()
        next_prune = monotonic()
        while not stop.is_set():
            try:
                result = drain.drain_once()
                state["last_error"] = None
                state["consecutive_failures"] = 0
                state["retry_delay_seconds"] = 0.0
                if result.attempted:
                    state["total_successful_batches"] += 1
                    state["destination_committed_rows"] += result.acknowledged
                # Maintenance is bounded and never runs on the producer.
                # Drain first so new durable work has priority over retention.
                if not result.attempted and monotonic() >= next_prune:
                    try:
                        options, spots, backlog = _prune(
                            factory, symbol, time_ns() - history_seconds * 1_000_000_000)
                        state["pruned_option_rows"] += options
                        state["pruned_spot_rows"] += spots
                        state["last_prune_error"] = None
                        next_prune = monotonic() + (5 if backlog else 60)
                    except Exception as exc:
                        state["last_prune_error"] = type(exc).__name__
                        next_prune = monotonic() + 5
                publish()
                if not result.attempted:
                    stop.wait(.05)
            except Exception as exc:
                state["last_error"] = type(exc).__name__
                state["consecutive_failures"] += 1
                state["total_failures"] += 1
                delay = min(.05 * 2 ** min(state["consecutive_failures"] - 1, 6), 3.2)
                state["retry_delay_seconds"] = delay
                publish()
                stop.wait(delay)
    finally:
        engine.dispose()
        # Do not wait on the telemetry feeder if the parent is shutting down.
        status_queue.cancel_join_thread()


class IVSpoolProcess:
    def __init__(self, *, database, spool, batch_size, symbol, history_seconds):
        if symbol not in {"NIFTY", "BANKNIFTY"} or history_seconds < 2:
            raise ValueError("IV_SPOOL_PROCESS_CONFIG_INVALID")
        self.database = str(Path(database).resolve(strict=True))
        self.spool = spool
        self.batch_size = batch_size
        self.symbol = symbol
        self.history_seconds = history_seconds
        self._ctx = get_context("spawn")
        self._process = None
        self._stop = None
        self._queue = None
        self._status: dict[str, Any] = {}

    def start(self):
        if self._process is not None:
            if self._process.is_alive():
                if self._stop.is_set():
                    raise RuntimeError("IV_SPOOL_WORKER_STOP_PENDING")
                return
            self.stop()
        self._stop = self._ctx.Event()
        ready = self._ctx.Event()
        self._queue = self._ctx.Queue(maxsize=16)
        self._status = {}
        self._process = self._ctx.Process(
            target=_run, name=f"iv-history-{self.symbol.lower()}", daemon=True,
            args=(self.database, self.spool.path, self.spool.max_pending,
                  self.batch_size, self.symbol, self.history_seconds,
                  self._stop, ready, self._queue),
        )
        self._process.start()
        if not ready.wait(5) or not self._process.is_alive():
            self.stop()
            raise RuntimeError("IV_SPOOL_PROCESS_START_FAILED")

    def stop(self, timeout=5.0):
        if self._process is None:
            return True
        self._stop.set()
        if self._process.pid is not None:
            self._process.join(timeout)
        if self._process.is_alive():
            return False
        self._collect()
        self._process.close()
        self._process = None
        self._queue.close()
        self._queue = None
        return True

    def _collect(self):
        queue = self._queue
        if queue is not None:
            # Bounded consumption: health must not chase a busy writer.
            for _ in range(16):
                try:
                    self._status = queue.get_nowait()
                except (Empty, ValueError, OSError):
                    break

    def health(self):
        self._collect()
        process = self._process
        try:
            running = process is not None and process.is_alive()
            pid = process.pid if process is not None else None
        except ValueError:  # concurrent completed shutdown
            running, pid = False, None
        return {**self._status, "worker_running": running,
                "worker_pid": pid,
                "worker_mode": "ISOLATED_PROCESS",
                "last_error": (self._status.get("last_error") if running
                               else "IV_SPOOL_PROCESS_NOT_RUNNING")}
