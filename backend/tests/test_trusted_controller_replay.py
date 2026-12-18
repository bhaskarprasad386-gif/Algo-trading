import json

from app.backtesting.continuous_replay import ContinuousReplayResult
from app.backtesting.historical_timeline import SessionSource
from app.backtesting.scanner_registry import ScannerRegistry
from app.backtesting.trusted_controller_replay import (
    replay_from_trusted_controller_directory,
)


def write_record(root, day, source="drive"):
    (root / (day + ".json")).write_text(json.dumps({
        "version": 1, "session": day, "source": source,
        "manifest_sha256": "a" * 64, "finalized": True,
    }))


def test_two_day_records_pass_to_replay(monkeypatch, tmp_path):
    import app.backtesting.trusted_controller_replay as module
    days = ("2026-12-17", "2026-12-18")
    for day in days:
        write_record(tmp_path, day)
    observed = {}
    def replay(rows, registry, **kwargs):
        observed.update(kwargs)
        return ContinuousReplayResult(True, None, days, None)
    monkeypatch.setattr(module, "replay_controller_finalized_sessions", replay)
    result = replay_from_trusted_controller_directory(
        [SessionSource(day, "drive", False, False) for day in days],
        ScannerRegistry(), trusted_root=tmp_path, completed_through=days[-1],
        resolve=lambda *a: None, source_kinds={}, guard=lambda: True)
    assert result.complete
    assert set(observed["controller_records"]) == set(days)


def test_missing_record_fails_without_replay(monkeypatch, tmp_path):
    import app.backtesting.trusted_controller_replay as module
    day = "2026-12-18"
    def forbidden(*args, **kwargs):
        raise AssertionError("replay must not run")
    monkeypatch.setattr(module, "replay_controller_finalized_sessions", forbidden)
    result = replay_from_trusted_controller_directory(
        [SessionSource(day, "local", False, False)],
        ScannerRegistry(), trusted_root=tmp_path, completed_through=day,
        resolve=lambda *a: None, source_kinds={}, guard=lambda: True)
    assert not result.complete and result.report is None


def test_guard_blocks_record_loading(monkeypatch, tmp_path):
    import app.backtesting.trusted_controller_replay as module
    day = "2026-12-18"
    monkeypatch.setattr(module, "load_controller_records",
                        lambda *args: (_ for _ in ()).throw(AssertionError("read forbidden")))
    result = replay_from_trusted_controller_directory(
        [SessionSource(day, "local", False, False)],
        ScannerRegistry(), trusted_root=tmp_path, completed_through=day,
        resolve=lambda *a: None, source_kinds={}, guard=lambda: False)
    assert not result.complete and "guard" in result.error


def test_controller_cache_overlap_rejected(monkeypatch, tmp_path):
    import pytest
    import app.backtesting.trusted_controller_replay as module
    from app.backtesting.verified_replay_cache import CacheEntry
    day = "2026-12-18"
    write_record(tmp_path, day, "local")
    archive = tmp_path / "candidate"
    archive.mkdir()
    def replay(rows, registry, *, resolve, **kwargs):
        with pytest.raises(ValueError, match="overlap"):
            resolve(day, "local")
        return ContinuousReplayResult(False, None, (day,), "isolated")
    monkeypatch.setattr(module, "replay_controller_finalized_sessions", replay)
    result = replay_from_trusted_controller_directory(
        [SessionSource(day, "local", False, False)],
        ScannerRegistry(), trusted_root=tmp_path, completed_through=day,
        resolve=lambda *args: CacheEntry(archive, day, 1, 12, True),
        source_kinds={}, guard=lambda: True)
    assert not result.complete


def test_separate_controller_and_cache_paths_allowed(monkeypatch, tmp_path):
    import app.backtesting.trusted_controller_replay as module
    from app.backtesting.verified_replay_cache import CacheEntry
    day = "2026-12-18"
    trusted = tmp_path / "controller"
    trusted.mkdir()
    archive = tmp_path / "cache"
    archive.mkdir()
    write_record(trusted, day, "local")
    def replay(rows, registry, *, resolve, **kwargs):
        assert resolve(day, "local").path == archive
        return ContinuousReplayResult(True, None, (day,), None)
    monkeypatch.setattr(module, "replay_controller_finalized_sessions", replay)
    result = replay_from_trusted_controller_directory(
        [SessionSource(day, "local", False, False)],
        ScannerRegistry(), trusted_root=trusted, completed_through=day,
        resolve=lambda *args: CacheEntry(archive, day, 1, 12, True),
        source_kinds={}, guard=lambda: True)
    assert result.complete
