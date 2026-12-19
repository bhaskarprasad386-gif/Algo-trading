import pytest

from app.backtesting.historical_timeline import SessionSource
from app.backtesting.scanner_registry import ScannerRegistry
from app.backtesting.latest_session_pipeline import replay_with_finalization_evidence


def test_unfinalized_day_never_reaches_archive_resolver():
    rows = (SessionSource("2026-12-16", "drive", False, False),
            SessionSource("2026-12-17", "local", False, False))
    def forbidden(*args, **kwargs):
        raise AssertionError("archive resolver must not be called")
    for evidence in (
        {"2026-12-16": True},
        {"2026-12-16": True, "2026-12-17": False},
        {"2026-12-16": True, "2026-12-17": 1},
        {"2026-12-16": True, "2026-12-17": True, "2026-12-18": True},
    ):
        result = replay_with_finalization_evidence(
            rows, ScannerRegistry(), completed_through="2026-12-17",
            finalized_sessions=evidence, resolve=forbidden,
            source_kinds={}, guard=lambda: True)
        assert not result.complete and result.report is None
        assert "finalization" in result.error


def test_valid_finalization_evidence_reaches_existing_pipeline(monkeypatch):
    import app.backtesting.latest_session_pipeline as module
    from app.backtesting.continuous_replay import ContinuousReplayResult
    captured = {}
    def fake_pipeline(rows, registry, **kwargs):
        captured.update(kwargs)
        return ContinuousReplayResult(True, None, ("2026-12-17",), None)
    monkeypatch.setattr(module, "replay_finalized_sessions", fake_pipeline)
    result = replay_with_finalization_evidence(
        (SessionSource("2026-12-17", "local", False, False),),
        ScannerRegistry(), completed_through="2026-12-17",
        finalized_sessions={"2026-12-17": True},
        resolve=lambda *args: None, source_kinds={}, guard=lambda: True,
        max_events=321, max_signals=123)
    assert result.complete
    assert captured["max_events"] == 321
    assert captured["max_signals"] == 123


@pytest.mark.parametrize("cutoff", ["2026-02-30", "2026-12-1", "bad"])
def test_invalid_cutoff_rejected(cutoff):
    with pytest.raises(ValueError):
        replay_with_finalization_evidence(
            (), ScannerRegistry(), completed_through=cutoff,
            finalized_sessions={}, resolve=lambda *a: None,
            source_kinds={}, guard=lambda: True)


@pytest.mark.parametrize("returned_days,guard_values", [
    (("2026-12-17",), (True, False)),
    (("2026-12-16",), (True, True)),
])
def test_strict_replay_refuses_unsafe_publication(
    monkeypatch, returned_days, guard_values,
):
    import app.backtesting.latest_session_pipeline as module
    from app.backtesting.continuous_replay import ContinuousReplayResult
    monkeypatch.setattr(
        module, "replay_finalized_sessions",
        lambda *args, **kwargs: ContinuousReplayResult(
            True, object(), returned_days, None),
    )
    checks = iter(guard_values)
    result = replay_with_finalization_evidence(
        (SessionSource("2026-12-17", "local", False, False),),
        ScannerRegistry(), completed_through="2026-12-17",
        finalized_sessions={"2026-12-17": True},
        resolve=lambda *args: None, source_kinds={},
        guard=lambda: next(checks),
    )
    assert not result.complete
    assert result.report is None
    assert "guard" in result.error or "coverage" in result.error


@pytest.mark.parametrize("inventory,evidence", [
    ((object(),), {"2026-12-17": True}),
    ((SessionSource("2026-02-30", "local", False, False),),
     {"2026-12-17": True}),
    ((SessionSource("2026-12-17", "unknown", False, False),),
     {"2026-12-17": True}),
    ((SessionSource("2026-12-17", "local", False, False),),
     {"2026-02-30": True}),
    ((SessionSource("2026-12-17", "local", False, False),),
     {17: True}),
])
def test_untrusted_inventory_and_evidence_dates_rejected(inventory, evidence):
    def forbidden(*args, **kwargs):
        raise AssertionError("invalid identities must not resolve archives")
    with pytest.raises(ValueError):
        replay_with_finalization_evidence(
            inventory, ScannerRegistry(), completed_through="2026-12-17",
            finalized_sessions=evidence, resolve=forbidden,
            source_kinds={}, guard=lambda: True)


def test_duplicate_report_sessions_rejected(monkeypatch):
    import app.backtesting.latest_session_pipeline as module
    from app.backtesting.continuous_replay import ContinuousReplayResult
    day = "2026-12-17"
    monkeypatch.setattr(
        module, "replay_finalized_sessions",
        lambda *args, **kwargs: ContinuousReplayResult(
            True, object(), (day, day), None),
    )
    result = replay_with_finalization_evidence(
        (SessionSource(day, "local", False, False),),
        ScannerRegistry(), completed_through=day,
        finalized_sessions={day: True},
        resolve=lambda *args: None, source_kinds={},
        guard=lambda: True,
    )
    assert not result.complete
    assert result.report is None
    assert "coverage" in result.error
