"""Detached catalog bridge tests: offline-only, fail-closed, multi-day."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.backtesting.detached_catalog_replay import replay_detached_catalog
from app.backtesting.historical_catalog import HistoricalRecord
from app.backtesting.scanner_registry import ReplaySignal, ScannerRegistry


def timestamp(day):
    return int(datetime(2026, 12, day, 9, 15,
                        tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()) * 10**9


def rows():
    for sequence, day in enumerate((16, 17), 1):
        stamp = timestamp(day)
        yield HistoricalRecord(
            "shared-index-runner", "NSE:CM:123", "tick", stamp - 1,
            {"underlying": "NIFTY", "received_at_wall_ns": stamp}, sequence)


class OfflineScanner:
    def on_event(self, event):
        return (ReplaySignal("offline-example", event.session,
                             event.timestamp_ns, event.instrument,
                             "BUY", "example", {}),)
    def finish(self):
        return ()


def registry():
    result = ScannerRegistry()
    result.register("offline-example", OfflineScanner)
    return result


def test_verified_two_day_catalog_replay():
    result = replay_detached_catalog(
        rows(), registry(), archive_sha256_verified=True,
        required_scanners=("offline-example",))
    assert result.report.complete
    assert result.records_consumed == 2
    assert (result.first_session, result.last_session) == (
        "2026-12-16", "2026-12-17")
    assert result.report.summaries[0].signals == 2


def test_unverified_archive_rejected():
    with pytest.raises(ValueError, match="verified"):
        replay_detached_catalog(rows(), registry(),
                                archive_sha256_verified=False)


def test_missing_required_adapter_does_not_consume_archive():
    def forbidden():
        raise AssertionError("archive must not be read")
        yield
    result = replay_detached_catalog(
        forbidden(), registry(), archive_sha256_verified=True)
    assert not result.report.complete
    assert result.records_consumed == 0


def test_record_limit_fails_closed():
    with pytest.raises(ValueError, match="limit"):
        replay_detached_catalog(
            rows(), registry(), archive_sha256_verified=True,
            required_scanners=("offline-example",), max_records=1)
