"""Opt-in durable IV history persistence.

Not enabled by the production runtime.
Source ACK follows durable spool commit.
Destination ACK follows successful destination commit.
"""
from __future__ import annotations

from dataclasses import asdict, is_dataclass
from functools import partial
from typing import Any, Iterable

from .durable_spool import DurableIVSpool
from .spool_destination import commit_iv_spool_batch
from .spool_projection import stage_iv_projection, StageResult
from .spool_worker import IVSpoolDrain, IVSpoolWorker


def observation_payload(sample: Any) -> dict[str, Any]:
    """Serialize a sample without silently dropping native IV metadata."""
    if isinstance(sample, dict):
        payload = dict(sample)
    elif is_dataclass(sample) and not isinstance(sample, type):
        payload = asdict(sample)
    else:
        raise TypeError("IV_SPOOL_UNSUPPORTED_SAMPLE")

    token = payload.get("token")
    timestamp = payload.get("source_timestamp_ns")

    if not isinstance(token, str) or not token:
        raise ValueError("IV_SPOOL_INVALID_TOKEN")
    if type(timestamp) is not int or timestamp <= 0:
        raise ValueError("IV_SPOOL_INVALID_TIMESTAMP")

    return payload


class DurableIVHistoryPipeline:
    """Explicitly constructed pipeline; no automatic live activation."""

    def __init__(
        self,
        *,
        spool: DurableIVSpool,
        session_factory: Any,
        batch_size: int = 512,
    ) -> None:
        self.spool = spool
        self.drain = IVSpoolDrain(
            spool,
            partial(commit_iv_spool_batch, session_factory),
            batch_size=batch_size,
        )
        self.worker = IVSpoolWorker(self.drain)

    def stage(
        self,
        observations: Iterable[Any],
        *,
        acknowledge_source,
    ) -> StageResult:
        payloads = [observation_payload(item) for item in observations]
        return stage_iv_projection(
            self.spool,
            payloads,
            acknowledge_source=acknowledge_source,
        )

    def drain_once(self):
        return self.drain.drain_once()

    def start(self) -> None:
        self.worker.start()

    def stop(self, timeout: float = 5.0) -> bool:
        return self.worker.stop(timeout)

    def health(self) -> dict[str, Any]:
        return {
            **self.spool.capacity_snapshot(),
            "worker_running": bool(
                self.worker.thread and self.worker.thread.is_alive()
            ),
            "last_error": self.worker.last_error,
            "consecutive_failures": self.worker.consecutive_failures,
            "total_failures": self.worker.total_failures,
            "total_successful_batches": (
                self.worker.total_successful_batches
            ),
            "retry_delay_seconds": self.worker.retry_delay_seconds,
        }


class ProcessIVHistoryPipeline(DurableIVHistoryPipeline):
    """Keep the producer receipt local; materialize in a spawned process."""

    def __init__(self, *, spool, session_factory, database, symbol, history_seconds,
                 batch_size=512):
        super().__init__(spool=spool, session_factory=session_factory, batch_size=batch_size)
        from .spool_process import IVSpoolProcess
        self.worker = IVSpoolProcess(
            database=database, spool=spool, batch_size=batch_size,
            symbol=symbol, history_seconds=history_seconds,
        )
        self.isolated_maintenance = True

    def stage(self, observations, *, acknowledge_source):
        return stage_iv_projection(
            self.spool, [observation_payload(item) for item in observations],
            acknowledge_source=acknowledge_source, preserve_first_source=True,
        )

    def ensure_running(self):
        # Runtime refresh checks ownership even when the attachment exists.
        # Restart only the live recorder, never a historical replay/backtest.
        self.worker.start()

    def drain_once(self):
        raise RuntimeError("IV_SPOOL_PROCESS_OWNS_DESTINATION")

    def worker_health(self):
        return self.worker.health()

    def health(self):
        return {**self.spool.capacity_snapshot(), **self.worker_health()}
