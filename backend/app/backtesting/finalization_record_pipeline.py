"""Connect trusted controller finalization records to read-only replay.

Record bytes are supplied by the archive controller integration, never
discovered from or inferred using the replay cache.
"""
from __future__ import annotations

from typing import Callable, Iterable, Mapping

from .continuous_replay import ContinuousReplayResult
from .finalization_record import parse_finalization_record, finalization_maps
from .historical_timeline import SessionSource
from .latest_session_pipeline import replay_with_bound_manifest_evidence
from .scanner_registry import ScannerRegistry
from .universal_replay import DEFAULT_SCANNERS
from .verified_replay_cache import CacheEntry


def replay_controller_finalized_sessions(
    inventory: Iterable[SessionSource],
    registry: ScannerRegistry,
    *,
    completed_through: str,
    controller_records: Mapping[str, bytes],
    resolve: Callable[[str, str], CacheEntry],
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
    start: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
) -> ContinuousReplayResult:
    """Require a matching controller record for every selected archive day."""
    rows = tuple(inventory)
    selected = {
        item.session for item in rows if isinstance(item, SessionSource)
        and (start is None or item.session >= start)
        and item.session <= completed_through
    }
    if not selected or set(controller_records) != selected:
        return ContinuousReplayResult(
            False, None, tuple(sorted(selected)),
            "missing or extra controller finalization record",
        )
    try:
        records = [parse_finalization_record(controller_records[day])
                   for day in sorted(selected)]
        for record in records:
            if record.session not in selected:
                raise ValueError("controller session mismatch")
            if not any(item.session == record.session and item.source == record.source
                       for item in rows):
                raise ValueError("controller archive source mismatch")
        evidence, digests = finalization_maps(records)
    except (ValueError, TypeError):
        return ContinuousReplayResult(
            False, None, tuple(sorted(selected)),
            "invalid controller finalization record",
        )

    # Limit each session to the exact source attested by the controller:
    # do not fall back to a different archive with the same session date.
    trusted_sources = {record.session: record.source for record in records}
    restricted_inventory = tuple(
        item for item in rows if item.session not in selected
        or item.source == trusted_sources[item.session]
    )
    return replay_with_bound_manifest_evidence(
        restricted_inventory, registry, completed_through=completed_through,
        finalized_sessions=evidence, manifest_sha256=digests,
        resolve=resolve, source_kinds=source_kinds, guard=guard,
        start=start, scanners=scanners, required_scanners=required_scanners,
        max_events=max_events, max_signals=max_signals,
    )
