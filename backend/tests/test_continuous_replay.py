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

def test_early_impulse_native_converter_is_dispatched(monkeypatch, tmp_path):
    from app.backtesting.routed_timeline_preflight import RoutedSession
    from app.backtesting.verified_replay_cache import CacheEntry
    from app.backtesting.verified_replay_router import ReplayRoute, EARLY_IMPULSE_JOURNAL
    from app.backtesting.scanner_registry import ReplayEvent
    import app.backtesting.continuous_replay as module

    day = "2026-12-16"
    route = ReplayRoute("early-impulse", EARLY_IMPULSE_JOURNAL, day, ("journal.sqlite",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)
    calls = []
    def converted(e, *, max_rows):
        calls.append((e.session, max_rows))
        yield ReplayEvent(day, 1, "NIFTY", {"underlying": "NIFTY"})
    monkeypatch.setattr(module, "iter_verified_early_impulse_events", converted)

    class Noop:
        def on_event(self, event):
            return ()
        def finish(self):
            return ()

    registry = ScannerRegistry()
    registry.register("early-impulse-pro", Noop)
    result = replay_continuous_jsonl(
        timeline, registry, guard=lambda: True,
        scanners=("early-impulse-pro",))
    assert result.complete
    assert calls == [(day, 2_000_000)]

def test_missing_adapter_fails_before_archive_read(monkeypatch, tmp_path):
    from app.backtesting.routed_timeline_preflight import RoutedSession
    from app.backtesting.verified_replay_cache import CacheEntry
    from app.backtesting.verified_replay_router import ReplayRoute, NORMALIZED_JSONL
    import app.backtesting.continuous_replay as module

    day = "2026-12-16"
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    route = ReplayRoute("universal", NORMALIZED_JSONL, day, ("events.jsonl",))
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)
    def forbidden(*args, **kwargs):
        raise AssertionError("archive must not be read without scanner coverage")
    monkeypatch.setattr(module, "iter_verified_jsonl_archive", forbidden)
    result = replay_continuous_jsonl(
        timeline, ScannerRegistry(), guard=lambda: True,
        scanners=("vptx-reversal",))
    assert not result.complete
    assert result.report is None
    assert "vptx-reversal" in result.error


def test_invalid_signal_limit_rejected():
    import pytest
    with pytest.raises(ValueError, match="invalid signal limit"):
        replay_continuous_jsonl(
            RoutedTimeline((), True, None), ScannerRegistry(),
            guard=lambda: True, max_signals=0)


def test_signal_limit_is_enforced_without_partial_results(monkeypatch, tmp_path):
    from app.backtesting.routed_timeline_preflight import RoutedSession
    from app.backtesting.verified_replay_cache import CacheEntry
    from app.backtesting.verified_replay_router import ReplayRoute, NORMALIZED_JSONL
    from app.backtesting.scanner_registry import ReplayEvent, ReplaySignal
    import app.backtesting.continuous_replay as module

    day = "2026-12-16"
    route = ReplayRoute("universal", NORMALIZED_JSONL, day, ("events.jsonl",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "drive", route, entry),), True, None)
    monkeypatch.setattr(module, "iter_verified_jsonl_archive",
        lambda *args, **kwargs: iter((ReplayEvent(day, 1, "NIFTY", {}),)))

    class TooManySignals:
        def on_event(self, event):
            return (
                ReplaySignal("vptx-reversal", day, 1, "NIFTY", "BUY", "V", {}),
                ReplaySignal("vptx-reversal", day, 1, "NIFTY", "SELL", "V", {}),
            )
        def finish(self):
            return ()

    registry = ScannerRegistry()
    registry.register("vptx-reversal", TooManySignals)
    result = replay_continuous_jsonl(
        timeline, registry, guard=lambda: True,
        scanners=("vptx-reversal",), max_signals=1)
    assert not result.complete
    assert result.report is None
    assert result.error == "ValueError"


def test_generator_scanner_selection_survives_preflight(monkeypatch, tmp_path):
    from app.backtesting.routed_timeline_preflight import RoutedSession
    from app.backtesting.verified_replay_cache import CacheEntry
    from app.backtesting.verified_replay_router import ReplayRoute, NORMALIZED_JSONL
    from app.backtesting.scanner_registry import ReplayEvent
    import app.backtesting.continuous_replay as module

    day = "2026-12-18"
    route = ReplayRoute("universal", NORMALIZED_JSONL, day, ("events.jsonl",))
    entry = CacheEntry(tmp_path, day, 1, 100, True)
    timeline = RoutedTimeline((RoutedSession(day, "local", route, entry),), True, None)
    monkeypatch.setattr(module, "iter_verified_jsonl_archive",
        lambda *args, **kwargs: iter((ReplayEvent(day, 1, "NIFTY", {}),)))

    class Noop:
        def on_event(self, event):
            return ()
        def finish(self):
            return ()

    registry = ScannerRegistry()
    registry.register("vptx-reversal", Noop)
    selected = (name for name in ("vptx-reversal",))
    result = replay_continuous_jsonl(
        timeline, registry, guard=lambda: True, scanners=selected)
    assert result.complete
    assert result.report.executed == ("vptx-reversal",)
    assert result.sessions == (day,)
