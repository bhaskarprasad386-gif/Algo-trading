"""Continuous scanner-state replay over verified normalized JSONL sessions.

Unlike per-session replay, one adapter instance survives session boundaries.
Only archives in the explicit ReplayEvent interchange format are supported.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable

from .routed_timeline_preflight import RoutedTimeline
from .scanner_registry import ScannerRegistry, ReplayEvent
from .universal_replay import UniversalReplayReport, run_universal_replay, DEFAULT_SCANNERS
from .verified_archive_events import iter_verified_jsonl_archive


@dataclass(frozen=True)
class ContinuousReplayResult:
    complete: bool
    report: UniversalReplayReport | None
    sessions: tuple[str, ...]
    error: str | None


def replay_continuous_jsonl(
    timeline: RoutedTimeline,
    registry: ScannerRegistry,
    *,
    guard: Callable[[], bool],
    scanners: Iterable[str] | str = "ALL_SCANNERS",
    required_scanners: Iterable[str] = DEFAULT_SCANNERS,
    max_events: int = 2_000_000,
) -> ContinuousReplayResult:
    """Run a single adapter lifecycle across all sessions, fail closed.

    No results escape if a later session fails. The reader re-verifies SHA256.
    Never use this path for native mailbox captures or SQLite journals without
    a separately validated normalized-event converter.
    """
    if not isinstance(timeline, RoutedTimeline) or not isinstance(registry, ScannerRegistry):
        raise TypeError("routed timeline and scanner registry required")
    if not callable(guard):
        raise TypeError("guard required")
    if type(max_events) is not int or max_events < 1:
        raise ValueError("invalid event limit")
    if not timeline.complete or not timeline.sessions:
        return ContinuousReplayResult(False, None, (), "timeline incomplete")
    dates = tuple(item.session for item in timeline.sessions)
    if dates != tuple(sorted(set(dates))):
        raise ValueError("unordered or duplicate sessions")
    # This API requires an explicitly normalized interchange format, not
    # the source-specific route's native journal/mailbox format.
    if any(item.route.source_kind != "normalized_replay_jsonl" for item in timeline.sessions):
        return ContinuousReplayResult(False, None, dates, "normalized ReplayEvent archive required")

    observed_sessions: set[str] = set()

    def events():
        count = 0
        previous = None
        for item in timeline.sessions:
            if not guard():
                raise RuntimeError("backup guard deferred replay")
            session_count = 0
            for event in iter_verified_jsonl_archive(item.entry, max_events=max_events):
                if count % 4096 == 0 and not guard():
                    raise RuntimeError("backup guard deferred replay")
                if not isinstance(event, ReplayEvent):
                    raise ValueError("invalid normalized replay event")
                key = (event.session, event.timestamp_ns)
                if previous is not None and key < previous:
                    raise ValueError("cross-session event order violation")
                if event.session != item.session:
                    raise ValueError("event session differs from selected archive")
                previous = key
                count += 1
                session_count += 1
                if count > max_events:
                    raise ValueError("total replay event limit exceeded")
                yield event
            if not session_count:
                raise ValueError("selected archive contains zero replay events")
            observed_sessions.add(item.session)

    try:
        if not guard():
            return ContinuousReplayResult(False, None, dates, "backup guard deferred replay")
        report = run_universal_replay(
            events(), registry, scanners=scanners,
            required_scanners=required_scanners, allow_partial=False,
        )
        if not report.complete:
            return ContinuousReplayResult(False, None, dates, "missing scanner adapters")
        if observed_sessions != set(dates):
            return ContinuousReplayResult(False, None, dates, "incomplete event coverage")
        if not guard():
            return ContinuousReplayResult(False, None, dates, "backup guard deferred replay")
        return ContinuousReplayResult(True, report, dates, None)
    except (OSError, ValueError, RuntimeError) as exc:
        return ContinuousReplayResult(False, None, dates, type(exc).__name__)
