from pathlib import Path

import pytest

from app.backtesting.historical_timeline import SessionSource
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.latest_session_replay import prepare_through_completed_session


def test_includes_today_only_after_explicit_completed_cutoff(tmp_path):
    inventory = [
        SessionSource("2026-12-16", "drive", False, False),
        SessionSource("2026-12-17", "local", False, False),
        SessionSource("2026-12-18", "local", False, False),
    ]
    visited = []

    def resolve(day, source):
        visited.append((day, source))
        return CacheEntry(tmp_path, day, 1, 100, True)

    earlier = prepare_through_completed_session(
        inventory, completed_through="2026-12-17",
        resolve=resolve, guard=lambda: True,
    )
    assert earlier.complete
    assert [x.session for x in earlier.ready] == ["2026-12-16", "2026-12-17"]
    assert not any(day == "2026-12-18" for day, _ in visited)

    today = prepare_through_completed_session(
        inventory, completed_through="2026-12-18",
        resolve=resolve, guard=lambda: True,
    )
    assert today.complete
    assert [x.session for x in today.ready] == [
        "2026-12-16", "2026-12-17", "2026-12-18"
    ]


def test_today_missing_verified_data_fails_closed(tmp_path):
    inventory = [
        SessionSource("2026-12-17", "drive", False, False),
        SessionSource("2026-12-18", "local", False, False),
    ]
    def resolve(day, source):
        if day == "2026-12-18":
            raise ValueError("archive not finalized")
        return CacheEntry(tmp_path, day, 1, 100, True)

    report = prepare_through_completed_session(
        inventory, completed_through="2026-12-18",
        resolve=resolve, guard=lambda: True,
    )
    assert not report.complete
    assert report.failed[0][0] == "2026-12-18"


@pytest.mark.parametrize("cutoff", ["2026-12-32", "2026-2-18", "", None])
def test_rejects_invalid_cutoff(cutoff):
    with pytest.raises(ValueError):
        prepare_through_completed_session(
            (), completed_through=cutoff,
            resolve=lambda *_: None, guard=lambda: True,
        )
