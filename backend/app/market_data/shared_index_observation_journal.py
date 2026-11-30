"""Durable append-only journal for accepted Shared Index Runner observations."""

from __future__ import annotations

from time import time_ns
from typing import Any

from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.bounded_buffer import BufferPriority
from app.market_data.ingestion import BoundedMarketDataIngestor
from app.market_data.persistence import DailySQLiteMarketDataRepository


class SharedIndexObservationJournal:
    """Persist broker observations independently from the latest-value cache.

    The journal stores one source-timestamped event per accepted instrument
    observation. Queue admission uses critical backpressure; saturation is
    surfaced to the state observer counter instead of silently evicting an
    older observation. SQLite WAL batches are drained on shutdown.
    """

    SOURCE = "shared-index-runner"
    TIMEFRAME = "tick"

    def __init__(
        self,
        path: str,
        *,
        queue_capacity: int = 10000,
        batch_size: int = 250,
        flush_seconds: float = 0.25,
        put_timeout_seconds: float = 2.0,
    ) -> None:
        if not str(path).strip():
            raise ValueError("journal path is required")
        self.repository = DailySQLiteMarketDataRepository(str(path))
        self.ingestor = BoundedMarketDataIngestor(
            self.repository,
            max_queue=queue_capacity,
            batch_size=batch_size,
            flush_seconds=flush_seconds,
            put_timeout_seconds=put_timeout_seconds,
            record_source=self.SOURCE,
        )
        self._closed = False

    def start(self) -> None:
        if self._closed:
            raise RuntimeError("observation journal is closed")
        self.ingestor.start()

    def submit(self, record: Any) -> bool:
        if self._closed:
            raise RuntimeError("observation journal is closed")
        instrument = getattr(record, "instrument", None)
        timestamp_ns = getattr(record, "timestamp_ns", None)
        if instrument is None or not isinstance(timestamp_ns, int) or isinstance(timestamp_ns, bool) or timestamp_ns <= 0:
            raise ValueError("accepted observation requires instrument identity and source timestamp")
        payload = record.as_dict()
        payload["journal_received_at_ns"] = time_ns()
        event = HistoricalRecord(
            source=self.SOURCE,
            instrument=instrument.value,
            timeframe=self.TIMEFRAME,
            timestamp_ns=timestamp_ns,
            payload=payload,
        )
        return self.ingestor.submit_historical(event, priority=BufferPriority.CRITICAL)

    def snapshot(self) -> dict[str, Any]:
        return {
            "enabled": not self._closed,
            "source": self.SOURCE,
            "timeframe": self.TIMEFRAME,
            "writer": self.ingestor.snapshot(),
            "repository": self.repository.stats(),
        }

    def close(self, timeout: float = 10.0) -> None:
        if self._closed:
            return
        self.ingestor.close(timeout=timeout)
        self.repository.checkpoint(mode="PASSIVE")
        self.repository.close()
        self._closed = True
