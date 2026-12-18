from app.backtesting.continuous_replay import replay_continuous_jsonl
from app.backtesting.routed_timeline_preflight import RoutedTimeline
from app.backtesting.scanner_registry import ScannerRegistry


def test_incomplete_timeline_fails_closed():
    result = replay_continuous_jsonl(
        RoutedTimeline((), False, "missing"), ScannerRegistry(), guard=lambda: True)
    assert not result.complete and result.report is None


def test_empty_complete_timeline_fails_closed():
    result = replay_continuous_jsonl(
        RoutedTimeline((), True, None), ScannerRegistry(), guard=lambda: True)
    assert not result.complete and result.report is None


def test_invalid_event_limit_rejected():
    import pytest
    with pytest.raises(ValueError):
        replay_continuous_jsonl(
            RoutedTimeline((), True, None), ScannerRegistry(),
            guard=lambda: True, max_events=0)

def test_rejects_empty_selected_session(monkeypatch, tmp_path):
    from app.backtesting.routed_timeline_preflight import RoutedSession
    from app.backtesting.verified_replay_cache import CacheEntry
    from app.backtesting.verified_replay_router import ReplayRoute, NORMALIZED_JSONL
    import app.backtesting.continuous_replay as module

    day = "2026-12-16"
    route = ReplayRoute("universal", NORMALIZED_JSONL, day, ("events.jsonl",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)
    monkeypatch.setattr(module, "iter_verified_jsonl_archive", lambda *a, **kw: iter(()))

    class Noop:
        def on_event(self, event):
            return ()
        def finish(self):
            return ()

    registry = ScannerRegistry()
    registry.register("vptx-reversal", Noop)
    result = replay_continuous_jsonl(
        timeline, registry, guard=lambda: True,
        scanners=("vptx-reversal",))
    assert not result.complete
    assert result.report is None
    assert result.error == "ValueError"


def test_rejects_mismatched_session(monkeypatch, tmp_path):
    from app.backtesting.routed_timeline_preflight import RoutedSession
    from app.backtesting.verified_replay_cache import CacheEntry
    from app.backtesting.verified_replay_router import ReplayRoute, NORMALIZED_JSONL
    from app.backtesting.scanner_registry import ReplayEvent
    import app.backtesting.continuous_replay as module

    day = "2026-12-16"
    route = ReplayRoute("universal", NORMALIZED_JSONL, day, ("events.jsonl",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)
    monkeypatch.setattr(module, "iter_verified_jsonl_archive",
                        lambda *a, **kw: iter((ReplayEvent("2026-12-17", 1, "NIFTY", {}),)))
    class Noop:
        def on_event(self, event):
            return ()
        def finish(self):
            return ()
    registry = ScannerRegistry()
    registry.register("vptx-reversal", Noop)
    result = replay_continuous_jsonl(
        timeline, registry, guard=lambda: True, scanners=("vptx-reversal",))
    assert not result.complete and result.report is None
