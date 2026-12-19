"""Fail-closed preflight for chronological, detached multi-session replay.

This module never executes a strategy, accesses a broker, or controls backups.
It validates every selected cached archive before the caller may run any replay.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable, Mapping

from .archive_integrity import ArchiveIntegrityError
from .multi_session_prepare import PreparedSession, PreparationReport
from .verified_replay_cache import CacheEntry
from .verified_replay_router import ReplayRoute, inspect_replay_route


@dataclass(frozen=True)
class RoutedSession:
    session: str
    source: str
    route: ReplayRoute
    entry: CacheEntry


@dataclass(frozen=True)
class RoutedTimeline:
    sessions: tuple[RoutedSession, ...]
    complete: bool
    reason: str | None


def preflight_routed_timeline(
    prepared: PreparationReport,
    *,
    source_kinds: Mapping[str, str],
    guard: Callable[[], bool],
) -> RoutedTimeline:
    """Validate all sessions atomically as a *decision*, not a file mutation.

    No partial result is runnable. Source kinds are explicit per session;
    no scanner identity is guessed from suffix or JSON object shape.
    """
    if not isinstance(prepared, PreparationReport):
        raise TypeError("preparation report required")
    if not callable(guard):
        raise TypeError("backup guard required")
    if not prepared.complete:
        return RoutedTimeline((), False, "historical preparation incomplete")
    dates = [x.session for x in prepared.ready]
    if dates != sorted(set(dates)):
        raise ArchiveIntegrityError("duplicate or unordered sessions")
    if set(source_kinds) != set(dates):
        raise ValueError("explicit source kind required for every selected session")
    result: list[RoutedSession] = []
    for item in prepared.ready:
        if not guard():
            return RoutedTimeline((), False, "backup guard deferred replay")
        entry = CacheEntry(Path(item.path), item.session, item.part_count,
                           item.total_bytes, True)
        route = inspect_replay_route(entry, source_kind=source_kinds[item.session])
        if route.session != item.session:
            raise ArchiveIntegrityError("replay route session mismatch")
        result.append(RoutedSession(item.session, item.source, route, entry))
    if not guard():
        return RoutedTimeline((), False, "backup guard deferred replay")
    return RoutedTimeline(tuple(result), True, None)
