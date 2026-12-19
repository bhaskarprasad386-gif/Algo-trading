from app.backtesting.historical_timeline import SessionSource
from app.backtesting.scanner_registry import ScannerRegistry
from app.backtesting.verified_replay_cache import CacheEntry
from app.backtesting.continuous_replay import ContinuousReplayResult
from app.backtesting.latest_session_pipeline import replay_finalized_sessions


def test_pipeline_passes_three_verified_days_to_replay(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    from app.backtesting.routed_timeline_preflight import RoutedTimeline, RoutedSession
    from app.backtesting.verified_replay_router import ReplayRoute, NORMALIZED_JSONL

    inventory = (
        SessionSource("2026-12-16", "drive", False, False),
        SessionSource("2026-12-17", "drive", False, False),
        SessionSource("2026-12-18", "local", False, False),
    )
    seen = []
    def resolve(day, source):
        seen.append((day, source))
        return CacheEntry(tmp_path, day, 1, 100, True)
    def preflight(prepared, *, source_kinds, guard):
        rows = tuple(
            RoutedSession(item.session, item.source,
                          ReplayRoute("universal", source_kinds[item.session],
                                      item.session, ("events.jsonl",)),
                          CacheEntry(tmp_path, item.session, 1, 100, True))
            for item in prepared.ready
        )
        return RoutedTimeline(rows, True, None)
    def replay(timeline, registry, **kwargs):
        days = tuple(item.session for item in timeline.sessions)
        return ContinuousReplayResult(True, None, days, None)
    monkeypatch.setattr(module, "preflight_routed_timeline", preflight)
    monkeypatch.setattr(module, "replay_continuous_jsonl", replay)
    result = replay_finalized_sessions(
        inventory, ScannerRegistry(), completed_through="2026-12-18",
        resolve=resolve, guard=lambda: True,
        source_kinds={day: NORMALIZED_JSONL for day in
                      ("2026-12-16", "2026-12-17", "2026-12-18")},
    )
    assert result.complete
    assert result.sessions == ("2026-12-16", "2026-12-17", "2026-12-18")
    assert seen == [("2026-12-16", "drive"),
                    ("2026-12-17", "drive"), ("2026-12-18", "local")]


def test_pipeline_refuses_missing_today_before_replay(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    def forbidden(*args, **kwargs):
        raise AssertionError("partial archive must never reach replay")
    monkeypatch.setattr(module, "preflight_routed_timeline", forbidden)
    inventory = (
        SessionSource("2026-12-17", "drive", False, False),
        SessionSource("2026-12-18", "local", False, False),
    )
    def resolve(day, source):
        if day == "2026-12-18":
            raise ValueError("today not finalized")
        return CacheEntry(tmp_path, day, 1, 100, True)
    result = replay_finalized_sessions(
        inventory, ScannerRegistry(), completed_through="2026-12-18",
        resolve=resolve, guard=lambda: True,
        source_kinds={"2026-12-17": "normalized_replay_jsonl",
                      "2026-12-18": "normalized_replay_jsonl"},
    )
    assert not result.complete and result.report is None


def test_pipeline_rejects_undeclared_archive_type(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    monkeypatch.setattr(module, "preflight_routed_timeline",
                        lambda *a, **kw: (_ for _ in ()).throw(
                            AssertionError("must not preflight undeclared source")))
    result = replay_finalized_sessions(
        (SessionSource("2026-12-18", "local", False, False),),
        ScannerRegistry(), completed_through="2026-12-18",
        resolve=lambda day, source: CacheEntry(tmp_path, day, 1, 100, True),
        guard=lambda: True, source_kinds={},
    )
    assert not result.complete
    assert "source declaration" in result.error


def test_pipeline_forwards_resource_caps(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    from app.backtesting.routed_timeline_preflight import RoutedTimeline
    captured = {}
    monkeypatch.setattr(
        module, "preflight_routed_timeline",
        lambda *args, **kwargs: RoutedTimeline((), True, None),
    )
    def replay(timeline, registry, **kwargs):
        captured.update(kwargs)
        return ContinuousReplayResult(True, None, ("2026-12-18",), None)
    monkeypatch.setattr(module, "replay_continuous_jsonl", replay)
    result = replay_finalized_sessions(
        (SessionSource("2026-12-18", "local", False, False),),
        ScannerRegistry(), completed_through="2026-12-18",
        resolve=lambda day, source: CacheEntry(tmp_path, day, 1, 100, True),
        source_kinds={"2026-12-18": "normalized_replay_jsonl"},
        guard=lambda: True, max_events=321, max_signals=123,
    )
    assert result.complete
    assert captured["max_events"] == 321
    assert captured["max_signals"] == 123


def test_pipeline_rejects_invalid_caps_before_resolving(tmp_path):
    import pytest
    def forbidden(day, source):
        raise AssertionError("invalid resource limits must not access archives")
    for limits in (
        {"max_events": 0},
        {"max_events": True},
        {"max_signals": 0},
        {"max_signals": True},
    ):
        with pytest.raises(ValueError):
            replay_finalized_sessions(
                (SessionSource("2026-12-18", "local", False, False),),
                ScannerRegistry(), completed_through="2026-12-18",
                resolve=forbidden,
                source_kinds={"2026-12-18": "normalized_replay_jsonl"},
                guard=lambda: True, **limits,
            )


def test_strict_adapter_preflight_rejects_missing_scanners_without_archive_access():
    def forbidden(day, source):
        raise AssertionError("missing adapters must not access archive")
    result = replay_finalized_sessions(
        (SessionSource("2026-12-18", "local", False, False),),
        ScannerRegistry(), completed_through="2026-12-18",
        resolve=forbidden, guard=lambda: True,
        source_kinds={"2026-12-18": "normalized_replay_jsonl"},
        require_adapter_preflight=True,
    )
    assert not result.complete
    assert "missing offline scanner adapters" in result.error
    assert "vptx-reversal" in result.error


def test_adapter_preflight_flag_rejects_non_boolean():
    import pytest
    with pytest.raises(ValueError, match="adapter preflight"):
        replay_finalized_sessions(
            (SessionSource("2026-12-18", "local", False, False),),
            ScannerRegistry(), completed_through="2026-12-18",
            resolve=lambda *args: None, guard=lambda: True,
            source_kinds={"2026-12-18": "normalized_replay_jsonl"},
            require_adapter_preflight="yes",
        )


def test_strict_preflight_preserves_generator_selection_for_replay(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    from app.backtesting.routed_timeline_preflight import RoutedTimeline
    captured = {}
    registry = ScannerRegistry()

    class Noop:
        def on_event(self, event):
            return ()
        def finish(self):
            return ()

    registry.register("vptx-reversal", Noop)
    monkeypatch.setattr(module, "preflight_routed_timeline",
                        lambda *args, **kwargs: RoutedTimeline((), True, None))

    def replay(timeline, registry, **kwargs):
        captured["scanners"] = tuple(kwargs["scanners"])
        return ContinuousReplayResult(True, None, ("2026-12-18",), None)

    monkeypatch.setattr(module, "replay_continuous_jsonl", replay)
    result = replay_finalized_sessions(
        (SessionSource("2026-12-18", "local", False, False),),
        registry, completed_through="2026-12-18",
        resolve=lambda day, source: CacheEntry(tmp_path, day, 1, 100, True),
        source_kinds={"2026-12-18": "normalized_replay_jsonl"},
        guard=lambda: True, scanners=(name for name in ("vptx-reversal",)),
        require_adapter_preflight=True,
    )
    assert result.complete
    assert captured["scanners"] == ("vptx-reversal",)


def test_required_scanner_generator_is_preserved_for_actual_replay(monkeypatch, tmp_path):
    import app.backtesting.latest_session_pipeline as module
    from app.backtesting.routed_timeline_preflight import RoutedTimeline
    captured = {}
    registry = ScannerRegistry()

    class Noop:
        def on_event(self, event):
            return ()
        def finish(self):
            return ()

    registry.register("vptx-reversal", Noop)
    monkeypatch.setattr(module, "preflight_routed_timeline",
                        lambda *args, **kwargs: RoutedTimeline((), True, None))

    def replay(timeline, registry, **kwargs):
        captured["required"] = tuple(kwargs["required_scanners"])
        return ContinuousReplayResult(True, None, ("2026-12-18",), None)

    monkeypatch.setattr(module, "replay_continuous_jsonl", replay)
    result = replay_finalized_sessions(
        (SessionSource("2026-12-18", "local", False, False),),
        registry, completed_through="2026-12-18",
        resolve=lambda day, source: CacheEntry(tmp_path, day, 1, 100, True),
        source_kinds={"2026-12-18": "normalized_replay_jsonl"},
        guard=lambda: True, scanners="ALL_SCANNERS",
        required_scanners=(name for name in ("vptx-reversal",)),
        require_adapter_preflight=True,
    )
    assert result.complete
    assert captured["required"] == ("vptx-reversal",)


def test_invalid_scanner_selections_fail_before_archive_resolution():
    import pytest

    def forbidden(day, source):
        raise AssertionError("invalid scanner selection must not access archives")

    cases = (
        {"scanners": ("vptx-reversal", "vptx-reversal")},
        {"scanners": ()},
        {"scanners": ("vptx-reversal", "")},
        {"required_scanners": ("vptx-reversal", "vptx-reversal")},
        {"required_scanners": ("vptx-reversal", None)},
    )
    for selection in cases:
        with pytest.raises(ValueError, match="invalid or duplicate"):
            replay_finalized_sessions(
                (SessionSource("2026-12-18", "local", False, False),),
                ScannerRegistry(), completed_through="2026-12-18",
                resolve=forbidden, guard=lambda: True,
                source_kinds={"2026-12-18": "normalized_replay_jsonl"},
                **selection,
            )


def test_strict_preflight_rejects_broken_adapter_before_archive_fetch():
    registry = ScannerRegistry()
    registry.register("vptx-reversal", lambda: object())

    def forbidden(day, source):
        raise AssertionError("broken adapter must not trigger archive fetch")

    result = replay_finalized_sessions(
        (SessionSource("2026-12-18", "local", False, False),),
        registry, completed_through="2026-12-18",
        resolve=forbidden, guard=lambda: True,
        source_kinds={"2026-12-18": "normalized_replay_jsonl"},
        scanners=("vptx-reversal",), require_adapter_preflight=True,
    )
    assert not result.complete
    assert result.report is None
    assert "missing offline scanner adapters" in result.error
    assert "vptx-reversal" in result.error
