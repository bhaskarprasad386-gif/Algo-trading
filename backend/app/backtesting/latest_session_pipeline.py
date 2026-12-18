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


def replay_with_finalization_evidence(
    inventory: Iterable[SessionSource],
    registry: ScannerRegistry,
    *,
    completed_through: str,
    finalized_sessions: Mapping[str, bool],
    resolve: Callable[[str, str], CacheEntry],
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
    start: str | None = None,
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
    max_signals: int = 2_000_000,
) -> ContinuousReplayResult:
    """Strict entrypoint: require independent session-finalization evidence.

    The caller must obtain finalized_sessions from its trusted archive
    finalization controller. A discovered or SHA-verified archive alone does
    not prove market-session completion. No live/backup side effects.
    """
    from datetime import date

    if not callable(guard):
        raise TypeError("backup guard required")
    if not isinstance(finalized_sessions, Mapping):
        raise TypeError("finalization evidence mapping required")
    try:
        cutoff = date.fromisoformat(completed_through)
        if cutoff.isoformat() != completed_through:
            raise ValueError("noncanonical cutoff")
        begin = date.fromisoformat(start) if start is not None else None
        if begin is not None and (begin.isoformat() != start or begin > cutoff):
            raise ValueError("invalid start")
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid finalized session date range") from exc
    rows = tuple(inventory)
    # Inventory and evidence are external inputs. Reject malformed identities
    # rather than silently omitting a day from the finalized-session gate.
    for item in rows:
        if not isinstance(item, SessionSource):
            raise ValueError("invalid session inventory record")
        try:
            day = date.fromisoformat(item.session)
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid session inventory date") from exc
        if day.isoformat() != item.session or item.source not in ("drive", "local"):
            raise ValueError("invalid session inventory identity")
    for day in finalized_sessions:
        if not isinstance(day, str):
            raise ValueError("invalid finalization evidence date")
        try:
            parsed = date.fromisoformat(day)
        except ValueError as exc:
            raise ValueError("invalid finalization evidence date") from exc
        if parsed.isoformat() != day:
            raise ValueError("invalid finalization evidence date")
    selected = {item.session for item in rows
                if (begin is None or item.session >= start)
                and item.session <= completed_through}
    if not selected:
        return ContinuousReplayResult(False, None, (), "no selected finalized sessions")
    if (set(finalized_sessions) != selected
            or any(type(finalized_sessions[day]) is not bool
                   or not finalized_sessions[day] for day in selected)):
        return ContinuousReplayResult(
            False, None, tuple(sorted(selected)),
            "missing or unconfirmed session-finalization evidence",
        )
    if not guard():
        return ContinuousReplayResult(False, None, (), "backup guard deferred replay")
    result = replay_finalized_sessions(
        rows, registry, completed_through=completed_through,
        resolve=resolve, source_kinds=source_kinds, guard=guard,
        start=start, scanners=scanners, required_scanners=required_scanners,
        max_events=max_events, max_signals=max_signals,
    )
    # The backup guard may flip while a long replay is running. Never publish
    # its report unless the guard still permits work after the final event.
    if not guard():
        return ContinuousReplayResult(
            False, None, result.sessions, "backup guard deferred replay")
    if result.complete and set(result.sessions) != selected:
        return ContinuousReplayResult(
            False, None, result.sessions, "finalized session coverage mismatch")
    return result
