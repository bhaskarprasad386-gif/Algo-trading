from pathlib import Path

import pytest

from app.backtesting.routed_timeline_preflight import RoutedSession, RoutedTimeline
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_replay_router import ReplayRoute, VPTX_MAILBOX
from app.backtesting.routed_timeline_execution import execute_routed_timeline


def timeline():
    sessions = []
    for day in ("2026-12-16", "2026-12-17"):
        route = ReplayRoute("vptx-reversal", VPTX_MAILBOX, day, ("ticks.jsonl",))
        entry = CacheEntry(Path("/detached") / day, day, 1, 100, True)
        sessions.append(RoutedSession(day, "drive", route, entry))
    return RoutedTimeline(tuple(sessions), True, None)


def successful(entry, *, source_kind, max_rows, segment):
    return {"replay_route": {"session": entry.session, "source_kind": source_kind,
                             "scanner": "vptx-reversal", "parts": ["ticks.jsonl"]}}


def test_successful_ordered_execution():
    result = execute_routed_timeline(timeline(), guard=lambda: True, executor=successful)
    assert result.complete and result.attempted_sessions == 2
    assert [x["replay_route"]["session"] for x in result.results] == [
        "2026-12-16", "2026-12-17"]


def test_failure_does_not_publish_partial_results():
    def fail_second(entry, **kwargs):
        if entry.session == "2026-12-17":
            raise ValueError("bad archive")
        return successful(entry, **kwargs)
    result = execute_routed_timeline(timeline(), guard=lambda: True, executor=fail_second)
    assert not result.complete and result.results == ()
    assert result.attempted_sessions == 2


def test_guard_prevents_execution():
    result = execute_routed_timeline(timeline(), guard=lambda: False, executor=successful)
    assert not result.complete and result.attempted_sessions == 0


def test_wrong_result_provenance_rejected():
    def wrong(entry, **kwargs):
        return {"replay_route": {"session": "2026-12-15",
                                  "source_kind": kwargs["source_kind"]}}
    result = execute_routed_timeline(timeline(), guard=lambda: True, executor=wrong)
    assert not result.complete and result.results == ()


def test_incomplete_preflight_rejected():
    result = execute_routed_timeline(RoutedTimeline((), False, "missing"),
                                     guard=lambda: True, executor=successful)
    assert not result.complete and result.results == ()
