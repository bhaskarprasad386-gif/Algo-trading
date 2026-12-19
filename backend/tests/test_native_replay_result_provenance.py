"""Native replay results must match the preflighted scanner and archive parts."""
import pytest

from app.backtesting.routed_timeline_execution import execute_routed_timeline
from app.backtesting.routed_timeline_preflight import RoutedSession, RoutedTimeline
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_replay_router import ReplayRoute, VPTX_MAILBOX


@pytest.mark.parametrize("overrides", [
    {"scanner": "positioning"},
    {"parts": ["other.jsonl"]},
    {"parts": []},
    {"session": "2026-12-17"},
    {"source_kind": "positioning_sqlite_journal"},
])
def test_native_replay_rejects_forged_result_provenance(tmp_path, overrides):
    day = "2026-12-16"
    route = ReplayRoute("vptx-reversal", VPTX_MAILBOX, day, ("capture.jsonl",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)

    def executor(*args, **kwargs):
        reported = {
            "scanner": route.scanner,
            "session": day,
            "source_kind": VPTX_MAILBOX,
            "parts": ["capture.jsonl"],
        }
        reported.update(overrides)
        return {"replay_route": reported, "research_only": True}

    result = execute_routed_timeline(timeline, guard=lambda: True, executor=executor)
    assert not result.complete
    assert result.results == ()
    assert result.attempted_sessions == 1
    assert result.error == "2026-12-16: ValueError"


def test_native_replay_accepts_matching_result_provenance(tmp_path):
    day = "2026-12-16"
    route = ReplayRoute("vptx-reversal", VPTX_MAILBOX, day, ("capture.jsonl",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)

    def executor(*args, **kwargs):
        return {"replay_route": {
            "scanner": route.scanner,
            "session": day,
            "source_kind": VPTX_MAILBOX,
            "parts": ["capture.jsonl"],
        }}
    result = execute_routed_timeline(timeline, guard=lambda: True, executor=executor)
    assert result.complete
    assert len(result.results) == 1
