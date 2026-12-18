"""Read-only end-to-end preparation and continuous replay for finalized sessions.

No VPS, rclone, broker, or backup side effects. The caller supplies verified
cache resolution, finalized cutoff, archive source kinds, and resource guard.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable, Mapping

from .historical_timeline import SessionSource
from .latest_session_replay import prepare_through_completed_session
from .routed_timeline_preflight import preflight_routed_timeline
from .continuous_replay import ContinuousReplayResult, replay_continuous_jsonl
from .scanner_registry import ScannerRegistry
from .universal_replay import DEFAULT_SCANNERS
from .verified_replay_cache import CacheEntry


def replay_finalized_sessions(
    inventory: Iterable[SessionSource],
    registry: ScannerRegistry,
    *,
    completed_through: str,
    resolve: Callable[[str, str], CacheEntry],
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
    start: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
) -> ContinuousReplayResult:
    """Fail closed at every stage; never return a partial scanner report."""
    if not isinstance(registry, ScannerRegistry):
        raise TypeError("scanner registry required")
    if not callable(guard):
        raise TypeError("backup guard required")
    if type(max_events) is not int or max_events < 1:
        raise ValueError("invalid event limit")
    if type(max_signals) is not int or max_signals < 1:
        raise ValueError("invalid signal limit")
    prepared = prepare_through_completed_session(
        inventory, completed_through=completed_through,
        resolve=resolve, guard=guard, start=start,
    )
    dates = tuple(item.session for item in prepared.ready)
    if not prepared.complete:
        return ContinuousReplayResult(
            False, None, dates, "historical session preparation incomplete")
    # Explicit kinds must cover precisely the selected finalized sessions.
    # Never guess journal types from filenames or accept an extra future day.
    if set(source_kinds) != set(dates):
        return ContinuousReplayResult(
            False, None, dates, "missing or extra archive source declaration")
    timeline = preflight_routed_timeline(
        prepared, source_kinds=source_kinds, guard=guard)
    if not timeline.complete:
        return ContinuousReplayResult(
            False, None, dates, timeline.reason or "archive preflight failed")
    return replay_continuous_jsonl(
        timeline, registry, guard=guard, scanners=scanners,
        required_scanners=required_scanners, max_events=max_events,
        max_signals=max_signals,
    )
