import json

from app.backtesting.continuous_replay import ContinuousReplayResult
from app.backtesting.historical_timeline import SessionSource
from app.backtesting.scanner_registry import ScannerRegistry
from app.backtesting.finalization_record_pipeline import replay_controller_finalized_sessions


def record(day, source="drive"):
    return json.dumps({
        "version": 1, "session": day, "source": source,
        "manifest_sha256": "a" * 64, "finalized": True,
    }).encode()


def test_controller_attestation_restricts_source_and_forwards_digest(monkeypatch):
    import app.backtesting.finalization_record_pipeline as module
    day = "2026-12-18"
    captured = {}
    def replay(rows, registry, **kwargs):
        captured["rows"] = tuple(rows)
        captured.update(kwargs)
        return ContinuousReplayResult(True, None, (day,), None)
    monkeypatch.setattr(module, "replay_with_bound_manifest_evidence", replay)
    result = replay_controller_finalized_sessions(
        (SessionSource(day, "local", False, False),
         SessionSource(day, "drive", False, False)),
        ScannerRegistry(), completed_through=day,
        controller_records={day: record(day, "drive")},
        resolve=lambda *a: None, source_kinds={}, guard=lambda: True)
    assert result.complete
    assert len(captured["rows"]) == 1
    assert captured["rows"][0].source == "drive"
    assert captured["manifest_sha256"] == {day: "a" * 64}


def test_unmatched_controller_source_fails_before_resolver():
    day = "2026-12-18"
    def forbidden(*args):
        raise AssertionError("must not resolve")
    result = replay_controller_finalized_sessions(
        (SessionSource(day, "local", False, False),),
        ScannerRegistry(), completed_through=day,
        controller_records={day: record(day, "drive")},
        resolve=forbidden, source_kinds={}, guard=lambda: True)
    assert not result.complete and result.report is None


def test_missing_controller_record_fails_closed():
    day = "2026-12-18"
    result = replay_controller_finalized_sessions(
        (SessionSource(day, "local", False, False),),
        ScannerRegistry(), completed_through=day,
        controller_records={}, resolve=lambda *a: None,
        source_kinds={}, guard=lambda: True)
    assert not result.complete
    assert "controller" in result.error


def test_controller_record_for_different_day_rejected():
    day = "2026-12-18"
    result = replay_controller_finalized_sessions(
        (SessionSource(day, "local", False, False),),
        ScannerRegistry(), completed_through=day,
        controller_records={day: record("2026-12-17", "local")},
        resolve=lambda *args: (_ for _ in ()).throw(AssertionError("must not resolve")),
        source_kinds={}, guard=lambda: True)
    assert not result.complete and result.report is None


def test_guard_blocks_controller_processing_before_replay():
    day = "2026-12-18"
    result = replay_controller_finalized_sessions(
        (SessionSource(day, "local", False, False),),
        ScannerRegistry(), completed_through=day,
        controller_records={day: record(day, "local")},
        resolve=lambda *args: (_ for _ in ()).throw(AssertionError("must not resolve")),
        source_kinds={}, guard=lambda: False)
    assert not result.complete
    assert "guard" in result.error
