import pytest

import app.backtesting.drive_alert_backtest as module
from app.backtesting.continuous_replay import ContinuousReplayResult
from app.backtesting.historical_timeline import SessionSource
from app.backtesting.multi_session_prepare import PreparationReport, PreparedSession
from app.backtesting.routed_timeline_preflight import RoutedTimeline
from app.backtesting.scanner_registry import ReplaySignal, ScannerRegistry
from app.backtesting.alert_selection import SignalCondition
from app.backtesting.verified_replay_router import NORMALIZED_JSONL


def test_drive_workflow_forwards_custom_range_scanners_and_limits(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    prepared = PreparationReport(
        (PreparedSession(day, "drive", tmp_path, 1, 100),), (), day)
    seen = {}

    def prepare(inventory, **kwargs):
        seen["prepare"] = kwargs
        return prepared

    timeline = RoutedTimeline((), True, None)

    def preflight(value, **kwargs):
        seen["source_kinds"] = kwargs["source_kinds"]
        return timeline

    def replay(value, registry, **kwargs):
        seen["replay"] = kwargs
        emitted = ReplaySignal(
            scanner="custom-alert", session=day, timestamp_ns=123,
            instrument="BANKNIFTY", direction="BUY", pattern="breakout",
            metadata={"strength": 0.8},
        )
        from app.backtesting.universal_replay import UniversalReplayReport
        report = UniversalReplayReport(
            ("custom-alert",), ("custom-alert",), (),
            (), (emitted,),
        )
        return ContinuousReplayResult(True, report, (day,), None)

    monkeypatch.setattr(module, "prepare_historical_replay", prepare)
    monkeypatch.setattr(module, "preflight_routed_timeline", preflight)
    monkeypatch.setattr(module, "replay_continuous_jsonl", replay)

    result = module.run_drive_alert_backtest(
        registry=ScannerRegistry(), cache_root=tmp_path / "cache",
        guard=lambda: True, instrument="BANKNIFTY",
        start="2026-12-15", end=day, scanners=("custom-alert",),
        source_kind=NORMALIZED_JSONL, max_events=1234, max_signals=567,
        conditions=(
            SignalCondition("direction", "eq", "BUY"),
            SignalCondition("metadata.strength", "gte", 0.7),
        ),
    )

    assert result.complete
    assert seen["prepare"]["start"] == "2026-12-15"
    assert seen["prepare"]["end"] == day
    assert seen["source_kinds"] == {day: NORMALIZED_JSONL}
    assert seen["replay"]["scanners"] == ("custom-alert",)
    assert seen["replay"]["max_events"] == 1234
    assert seen["replay"]["max_signals"] == 567
    assert result.selection_report.matched == 1
    assert result.selection_report.by_scanner == {"custom-alert": 1}


def test_incomplete_drive_preparation_never_replays(monkeypatch, tmp_path):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    failed = PreparationReport((), ((day, "checksum mismatch"),), None)
    monkeypatch.setattr(module, "prepare_historical_replay", lambda *a, **k: failed)

    def forbidden(*args, **kwargs):
        raise AssertionError("incomplete archive must not be replayed")

    monkeypatch.setattr(module, "preflight_routed_timeline", forbidden)
    monkeypatch.setattr(module, "replay_continuous_jsonl", forbidden)
    result = module.run_drive_alert_backtest(
        registry=ScannerRegistry(), cache_root=tmp_path / "cache",
        guard=lambda: True,
    )
    assert not result.complete
    assert result.preparation is failed
    assert result.replay is None


def test_native_source_without_continuous_reader_rejected(tmp_path):
    with pytest.raises(ValueError, match="continuous replay reader"):
        module.run_drive_alert_backtest(
            registry=ScannerRegistry(), cache_root=tmp_path / "cache",
            guard=lambda: True, source_kind="vptx_accepted_mailbox",
        )


def test_native_drive_workflow_executes_verified_vptx_and_builds_native_report(
    monkeypatch, tmp_path
):
    day = "2026-12-16"
    monkeypatch.setattr(module, "discover_drive_sessions", lambda **kwargs: (
        SessionSource(day, "drive", False, False),
    ))
    prepared = PreparationReport(
        (PreparedSession(day, "drive", tmp_path, 1, 100),), (), day)
    monkeypatch.setattr(module, "prepare_historical_replay",
                        lambda *a, **k: prepared)
    timeline = RoutedTimeline((), True, None)
    monkeypatch.setattr(module, "preflight_routed_timeline",
                        lambda *a, **k: timeline)

    from app.backtesting.routed_timeline_execution import TimelineExecution
    from app.backtesting.scanner_alert_report import build_native_alert_report

    calls = {}

    def execute(value, **kwargs):
        calls.update(kwargs)
        return TimelineExecution(True, ({
            "replay_route": {
                "session": day, "source_kind": "vptx_accepted_mailbox",
                "scanner": "vptx-reversal", "parts": ["mailbox.jsonl"],
            },
            "transitions": [],
            "notification_ring_gaps": 0,
            "observed_arrival_coverage_complete": True,
        },), 1, None)

    monkeypatch.setattr(
        "app.backtesting.routed_timeline_execution.execute_routed_timeline",
        execute,
    )
    result = module.run_drive_native_alert_backtest(
        cache_root=tmp_path / "cache", guard=lambda: True,
        source_kind="vptx_accepted_mailbox", instrument="BANKNIFTY",
        start=day, end=day, advanced_entry=True,
    )
    assert result.complete
    assert result.report["alert_coverage"] == "NOT_PROVEN"
    assert result.report["timestamp_coverage"] == "NOT_AVAILABLE_NATIVE_SESSION_AGGREGATES"
    assert calls["max_rows"] == 100_000


def test_native_drive_rejects_scanner_specific_flags(tmp_path):
    with pytest.raises(ValueError, match="only to VPT-X"):
        module.run_drive_native_alert_backtest(
            cache_root=tmp_path / "cache", guard=lambda: True,
            source_kind="positioning_sqlite_journal", advanced_entry=True,
        )
