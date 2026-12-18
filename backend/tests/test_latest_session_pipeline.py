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
