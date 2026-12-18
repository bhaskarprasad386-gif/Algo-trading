"""Fail-closed provenance checks for detached multi-session replay."""
import pytest

from app.backtesting.continuous_replay import replay_continuous_jsonl
from app.backtesting.routed_timeline_preflight import RoutedSession, RoutedTimeline
from app.backtesting.scanner_registry import ScannerRegistry
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.verified_replay_router import NORMALIZED_JSONL, ReplayRoute


@pytest.mark.parametrize("route_day,entry_day", [
    ("2026-12-17", "2026-12-16"),
    ("2026-12-16", "2026-12-17"),
])
def test_mismatched_archive_provenance_fails_before_read(
    monkeypatch, tmp_path, route_day, entry_day,
):
    import app.backtesting.continuous_replay as module

    def forbidden(*args, **kwargs):
        raise AssertionError("unverified archive read")
    monkeypatch.setattr(module, "iter_verified_jsonl_archive", forbidden)
    day = "2026-12-16"
    route = ReplayRoute("universal", NORMALIZED_JSONL, route_day, ("events.jsonl",))
    entry = CacheEntry(tmp_path, entry_day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)
    result = replay_continuous_jsonl(
        timeline, ScannerRegistry(), guard=lambda: True,
        scanners=("vptx-reversal",),
    )
    assert not result.complete
    assert result.report is None
    assert result.error == "routed archive provenance mismatch or unsupported source"


@pytest.mark.parametrize("kind,scanner", [
    (NORMALIZED_JSONL, "early-impulse"),
    ("early_impulse_sqlite_journal", "universal"),
])
def test_mismatched_scanner_source_fails_before_read(
    monkeypatch, tmp_path, kind, scanner,
):
    import app.backtesting.continuous_replay as module

    def forbidden(*args, **kwargs):
        raise AssertionError("mismatched scanner source must not be read")
    monkeypatch.setattr(module, "iter_verified_jsonl_archive", forbidden)
    monkeypatch.setattr(module, "iter_verified_early_impulse_events", forbidden)
    day = "2026-12-16"
    route = ReplayRoute(scanner, kind, day, ("events.jsonl",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)
    result = replay_continuous_jsonl(
        timeline, ScannerRegistry(), guard=lambda: True,
        scanners=("vptx-reversal",),
    )
    assert not result.complete
    assert result.report is None
    assert result.error == "routed archive provenance mismatch or unsupported source"
