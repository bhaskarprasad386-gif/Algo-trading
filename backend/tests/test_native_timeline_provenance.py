"""Native VPT-X/Positioning replay must reject mismatched source provenance."""
import pytest

from app.backtesting.routed_timeline_execution import execute_routed_timeline
from app.backtesting.routed_timeline_preflight import RoutedSession, RoutedTimeline
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_replay_router import (
    ReplayRoute, VPTX_MAILBOX, POSITIONING_JOURNAL,
)


@pytest.mark.parametrize("kind,scanner,route_day,cache_day", [
    (VPTX_MAILBOX, "positioning", "2026-12-16", "2026-12-16"),
    (POSITIONING_JOURNAL, "vptx-reversal", "2026-12-16", "2026-12-16"),
    (VPTX_MAILBOX, "vptx-reversal", "2026-12-17", "2026-12-16"),
    (POSITIONING_JOURNAL, "positioning", "2026-12-16", "2026-12-17"),
])
def test_native_archive_mismatch_rejected_without_execution(
    tmp_path, kind, scanner, route_day, cache_day,
):
    day = "2026-12-16"
    route = ReplayRoute(scanner, kind, route_day, ("capture.jsonl",))
    entry = CacheEntry(tmp_path, cache_day, 1, 100, True)
    timeline = RoutedTimeline(
        (RoutedSession(day, "drive", route, entry),), True, None)
    def forbidden(*args, **kwargs):
        raise AssertionError("native replay must not execute")
    result = execute_routed_timeline(
        timeline, guard=lambda: True, executor=forbidden)
    assert not result.complete
    assert result.results == ()
    assert result.attempted_sessions == 0
    assert result.error == "native replay archive provenance mismatch"
