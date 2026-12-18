"""Multi-session preparation regression tests."""
from pathlib import Path

from app.backtesting.historical_timeline import SessionSource
from app.backtesting.multi_session_prepare import prepare_historical_replay
from app.backtesting.verified_replay_cache import CacheDeferred, CacheEntry


def item(session, source):
    return SessionSource(session, source, False, False)


def test_prepares_all_sessions_in_date_order(tmp_path):
    calls = []
    def resolve(session, source):
        calls.append((session, source))
        return CacheEntry(tmp_path, session, 2, 100, False)
    report = prepare_historical_replay([
        item("2026-12-18", "local"), item("2026-12-16", "drive"),
        item("2026-12-17", "local"),
    ], resolve=resolve, guard=lambda: True)
    assert [x.session for x in report.ready] == [
        "2026-12-16", "2026-12-17", "2026-12-18"]
    assert report.complete
    assert report.latest_verified == "2026-12-18"


def test_local_failure_tries_drive_copy(tmp_path):
    def resolve(session, source):
        if source == "local":
            raise ValueError("bad local checksum")
        return CacheEntry(tmp_path, session, 1, 10, True)
    report = prepare_historical_replay([
        item("2026-12-16", "local"), item("2026-12-16", "drive"),
    ], resolve=resolve, guard=lambda: True)
    assert report.ready[0].source == "drive"


def test_missing_day_stops_and_reports(tmp_path):
    def resolve(session, source):
        if session == "2026-12-17":
            raise ValueError("corrupt")
        return CacheEntry(tmp_path, session, 1, 10, True)
    report = prepare_historical_replay([
        item("2026-12-16", "drive"), item("2026-12-17", "drive"),
        item("2026-12-18", "local"),
    ], resolve=resolve, guard=lambda: True)
    assert [x.session for x in report.ready] == ["2026-12-16"]
    assert report.failed[0][0] == "2026-12-17"
    assert not report.complete


def test_backup_guard_blocks_before_resolver():
    def resolve(session, source):
        raise AssertionError("must not fetch while backup busy")
    report = prepare_historical_replay([
        item("2026-12-16", "drive")
    ], resolve=resolve, guard=lambda: False)
    assert not report.ready
    assert report.failed[0][0] == "2026-12-16"


def test_cache_deferral_does_not_fallback(tmp_path):
    calls = []
    def resolve(session, source):
        calls.append(source)
        raise CacheDeferred("backup active")
    report = prepare_historical_replay([
        item("2026-12-16", "local"), item("2026-12-16", "drive")
    ], resolve=resolve, guard=lambda: True)
    assert calls == ["local"]
    assert not report.complete
