"""Opt-in projection-to-spool bridge for the IV sampler.

ACK of a source projection means all of its records have committed to the
independent durable spool, NOT that the destination history DB has committed.
The worker subsequently delivers the records with idempotent source keys.
Do not enable this bridge until source projection replay and expiry rollover
semantics have been reviewed together with the live sampler.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Iterable

from .durable_spool import DurableIVSpool


@dataclass(frozen=True)
class StageResult:
    staged: int
    already_staged: int
    source_acknowledged: bool


def stage_iv_projection(
    spool: DurableIVSpool,
    observations: Iterable[dict[str, Any]],
    *,
    acknowledge_source: Callable[[], None],
    preserve_first_source: bool = False,
) -> StageResult:
    """Stage the complete projection before acknowledging its source cursor.

    A partial staging failure leaves the projection unacknowledged; retries are
    safe because the spool deduplicates by (token, source_timestamp_ns).
    Source ACK failures also leave durable rows in the spool.
    """
    entries = []
    for row in observations:
        if not isinstance(row, dict):
            raise ValueError("IV_PROJECTION_INVALID_ROW")
        token = row.get("token")
        source_ns = row.get("source_timestamp_ns")
        if not isinstance(token, str) or not token or type(source_ns) is not int or source_ns <= 0:
            raise ValueError("IV_PROJECTION_INVALID_SOURCE_IDENTITY")
        entries.append((f"{token}:{source_ns}", row))
    staged, already = (spool.append_batch(entries, preserve_first_source=True)
                       if preserve_first_source else spool.append_batch(entries))
    acknowledge_source()
    return StageResult(staged, already, True)
