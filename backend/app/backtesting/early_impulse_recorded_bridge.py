"""Production Early Impulse recorded-journal replay integration.

Unlike a synthetic signal adapter, this calls the repository's existing
EarlyImpulseLiveRunner-based offline replay and returns its native audit
report. No synthetic BUY/SELL events are invented. The caller must supply
an immutable, verified, receive-order journal export.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .historical_catalog import HistoricalRecord


@dataclass(frozen=True)
class EarlyImpulseSegment:
    underlying: str
    roles: dict[str, str]
    structure_context: dict | None = None
    option_pair: dict | None = None
    confirmation_only: bool = False


def replay_recorded_early_impulse_segment(
    records: Iterable[HistoricalRecord],
    segment: EarlyImpulseSegment,
    *,
    verified_archive: bool,
    max_records: int = 2_000_000,
) -> dict:
    """Run the real offline Early Impulse runner for one contract segment.

    Result is a native research/audit report, not a UniversalReplayReport;
    no claim of live parity, trade P&L or production signal completeness.
    """
    if verified_archive is not True:
        raise ValueError("verified archive required")
    if type(max_records) is not int or max_records < 1:
        raise ValueError("positive record limit required")
    if segment.underlying not in {"NIFTY", "BANKNIFTY"}:
        raise ValueError("unsupported underlying")
    if (len(segment.roles) != 3 or
            set(segment.roles.values()) != {"spot", "future", "cross"}):
        raise ValueError("three canonical instrument roles required")
    if segment.confirmation_only and segment.structure_context is None:
        raise ValueError("confirmation replay requires pinned structure context")

    def bounded():
        count = 0
        for row in records:
            count += 1
            if count > max_records:
                raise ValueError("historical record limit exceeded")
            if not isinstance(row, HistoricalRecord):
                raise TypeError("historical record required")
            if type(row.sequence) is not int or row.sequence <= 0:
                raise ValueError("durable arrival sequence required")
            yield row

    # Lazy import: no production runner is loaded by universal replay discovery.
    from .early_impulse_replay import replay_early_impulse
    return replay_early_impulse(
        bounded(), roles=dict(segment.roles), underlying=segment.underlying,
        option_pair=segment.option_pair, dataset_kind="recorded",
        confirmation_only=segment.confirmation_only,
        structure_context=segment.structure_context,
    )
