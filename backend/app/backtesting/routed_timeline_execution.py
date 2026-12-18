"""Offline execution of a fully preflighted historical timeline.

Results are published only when every selected session finishes successfully.
No network, live scanner, broker or backup-service calls are made here.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Mapping

from .routed_timeline_preflight import RoutedTimeline
from .verified_replay_router import (
    replay_routed_archive, EARLY_IMPULSE_JOURNAL, VPTX_MAILBOX,
    POSITIONING_JOURNAL,
)
from .early_impulse_recorded_bridge import EarlyImpulseSegment


@dataclass(frozen=True)
class TimelineExecution:
    complete: bool
    results: tuple[dict, ...]
    attempted_sessions: int
    error: str | None


def execute_routed_timeline(
    timeline: RoutedTimeline, *,
    guard: Callable[[], bool],
    early_impulse_segments: Mapping[str, EarlyImpulseSegment] | None = None,
    max_rows: int = 100_000,
    executor: Callable[..., dict] = replay_routed_archive,
) -> TimelineExecution:
    """Execute selected sessions in order; never expose partial results as complete.

    This is per-session isolated execution, not a stitched stateful scanner
    replay. Cross-session signal statistics require a separate aggregation gate.
    """
    if not isinstance(timeline, RoutedTimeline):
        raise TypeError("routed timeline required")
    if not callable(guard) or not callable(executor):
        raise TypeError("guard and executor required")
    if type(max_rows) is not int or max_rows < 1:
        raise ValueError("invalid row limit")
    if not timeline.complete or not timeline.sessions:
        return TimelineExecution(False, (), 0, "timeline preflight incomplete")
    segments = dict(early_impulse_segments or {})
    dates = [item.session for item in timeline.sessions]
    if dates != sorted(set(dates)):
        raise ValueError("duplicate or unordered sessions")
    # Bind each verified route to its archive and scanner identity before
    # invoking any native replay engine. Never trust a stale RoutedTimeline.
    expected_scanners = {
        VPTX_MAILBOX: "vptx-reversal",
        POSITIONING_JOURNAL: "positioning",
        EARLY_IMPULSE_JOURNAL: "early-impulse",
    }
    for item in timeline.sessions:
        if (item.route.session != item.session
                or item.entry.session != item.session
                or expected_scanners.get(item.route.source_kind) != item.route.scanner):
            return TimelineExecution(
                False, (), 0, "native replay archive provenance mismatch")
    required_segments = {
        item.session for item in timeline.sessions
        if item.route.source_kind == EARLY_IMPULSE_JOURNAL
    }
    if set(segments) != required_segments:
        raise ValueError("Early Impulse segments must match selected sessions")
    staged: list[dict] = []
    for item in timeline.sessions:
        if not guard():
            return TimelineExecution(False, (), len(staged), "backup guard deferred replay")
        try:
            result = executor(
                item.entry, source_kind=item.route.source_kind,
                max_rows=max_rows,
                segment=segments.get(item.session),
            )
            if not isinstance(result, dict):
                raise TypeError("invalid replay result")
            route = result.get("replay_route")
            if (not isinstance(route, dict)
                    or route.get("session") != item.session
                    or route.get("source_kind") != item.route.source_kind
                    or route.get("scanner") != item.route.scanner
                    or route.get("parts") != list(item.route.parts)):
                raise ValueError("replay result provenance mismatch")
            staged.append(result)
        except (OSError, ValueError, RuntimeError, TypeError) as exc:
            return TimelineExecution(
                False, (), len(staged) + 1,
                f"{item.session}: {type(exc).__name__}",
            )
    if not guard():
        return TimelineExecution(False, (), len(staged), "backup guard deferred replay")
    return TimelineExecution(True, tuple(staged), len(staged), None)
