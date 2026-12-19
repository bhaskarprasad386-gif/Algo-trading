"""Convert detached historical catalog records into universal replay events.

Preserves caller-supplied arrival order; never sorts exchange timestamps.
The conversion is pure and does not read live sockets, send alerts or place orders.
"""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Iterable, Iterator

from .historical_catalog import HistoricalRecord
from .scanner_registry import ReplayEvent


class HistoricalConversionError(ValueError):
    pass


def convert_historical_records(
    rows: Iterable[HistoricalRecord], *,
    require_arrival_sequence: bool = True,
) -> Iterator[ReplayEvent]:
    previous_sequence: int | None = None
    previous_session: str | None = None
    for index, row in enumerate(rows, 1):
        if not isinstance(row, HistoricalRecord):
            raise HistoricalConversionError(f"invalid historical row {index}")
        payload = row.payload
        if not isinstance(payload, dict) and not hasattr(payload, "get"):
            raise HistoricalConversionError(f"missing payload {index}")
        underlying = payload.get("underlying")
        if underlying not in {"NIFTY", "BANKNIFTY"}:
            raise HistoricalConversionError(f"unknown underlying at row {index}")
        received_ns = payload.get("received_at_wall_ns")
        if type(received_ns) is not int or received_ns <= 0:
            raise HistoricalConversionError(f"missing receive timestamp at row {index}")
        sequence = row.sequence
        if require_arrival_sequence and (type(sequence) is not int or sequence < 0):
            raise HistoricalConversionError(f"missing arrival sequence at row {index}")
        if sequence is not None:
            if type(sequence) is not int or sequence < 0:
                raise HistoricalConversionError(f"invalid arrival sequence at row {index}")
            if previous_sequence is not None and sequence <= previous_sequence:
                raise HistoricalConversionError(f"non-monotonic arrival sequence at row {index}")
            previous_sequence = sequence
        # Historical event time uses the observed receive clock, not an
        # exchange clock which may be delayed or corrected on retransmission.
        session = datetime.fromtimestamp(received_ns // 1_000_000_000,
                                         tz=ZoneInfo('Asia/Kolkata')).date().isoformat()
        if previous_session is not None and session < previous_session:
            raise HistoricalConversionError(f"session regression at row {index}")
        previous_session = session
        data = dict(payload)
        data["_replay_source"] = row.source
        data["_replay_instrument_identity"] = row.instrument
        data["_replay_arrival_sequence"] = sequence
        data["_replay_exchange_timestamp_ns"] = row.timestamp_ns
        yield ReplayEvent(session, received_ns, underlying, data)
