from pathlib import Path
import hashlib
import pytest

from app.backtesting.historical_data_fetch import fetch_historical_sessions, read_verified_historical_file, HistoricalFetchReport, HistoricalSession
from app.backtesting.local_historical_data_fetch import LocalArchiveFile, LocalDataFetchResult
from app.backtesting.multi_session_prepare import PreparedSession


class DriveResult:
    def __init__(self, dates, files=(), failed=(), error=None):
        self.fetched_sessions = tuple(PreparedSession(d, "drive", Path("/cache") / d, 1, 5) for d in dates)
        self.files = tuple(files)
        self.failed_sessions = tuple(failed)
        self.error = error


def local_result(*days):
    return LocalDataFetchResult(
        tuple(days),
        tuple(LocalArchiveFile(day, "ticks.bin", 5, "a" * 64, Path("/archive") / day / "ticks.bin") for day in days),
        (), False,
    )


def test_unified_fetch_local_first_drive_only_missing_dates(tmp_path):
    requested = ["2026-12-16", "2026-12-17"]
    seen = []
    def drive(**kwargs):
        seen.append(kwargs["sessions"])
        return DriveResult(
            ("2026-12-16",),
            (LocalArchiveFile("2026-12-16", "ticks.bin", 5, "a" * 64, tmp_path / "cached"),),
        )
    report = fetch_historical_sessions(
        archive_root=tmp_path, cache_root=tmp_path / "cache",
        guard=lambda: True, sessions=requested,
        local_fetch=lambda **kwargs: local_result("2026-12-17"),
        drive_fetch=drive,
    )
    assert report.complete
    assert seen == [("2026-12-16",)]
    assert [(s.session, s.source) for s in report.sessions] == [
        ("2026-12-16", "drive"), ("2026-12-17", "local"),
    ]


def test_unified_fetch_does_not_contact_drive_when_local_complete(tmp_path):
    def forbidden(**kwargs):
        raise AssertionError("Drive must not be contacted")
    report = fetch_historical_sessions(
        archive_root=tmp_path, cache_root=tmp_path / "cache",
        guard=lambda: True, sessions=["2026-12-17"],
        local_fetch=lambda **kwargs: local_result("2026-12-17"),
        drive_fetch=forbidden,
    )
    assert report.complete


def test_unified_fetch_reports_missing_date_instead_of_silent_success(tmp_path):
    report = fetch_historical_sessions(
        archive_root=tmp_path, cache_root=tmp_path / "cache",
        guard=lambda: True, sessions=["2026-12-16"],
        local_fetch=lambda **kwargs: local_result(),
        drive_fetch=lambda **kwargs: DriveResult((), failed=(("2026-12-16", "not on Drive"),)),
    )
    assert not report.complete
    assert report.failed == (("2026-12-16", "drive: not on Drive"),)


def test_unified_fetch_guard_defers_before_any_source_access(tmp_path):
    def forbidden(**kwargs):
        raise AssertionError("busy backup must prevent access")
    report = fetch_historical_sessions(
        archive_root=tmp_path, cache_root=tmp_path / "cache",
        guard=lambda: False, sessions=["2026-12-16"],
        local_fetch=forbidden, drive_fetch=forbidden,
    )
    assert report.deferred
    assert not report.complete


def test_unified_fetch_invalid_dates_rejected_before_io(tmp_path):
    with pytest.raises(ValueError):
        fetch_historical_sessions(
            archive_root=tmp_path, cache_root=tmp_path / "cache",
            guard=lambda: True, sessions=["2026-12-16", "2026-12-16"],
        )


def test_unified_fetch_missing_local_root_uses_drive(tmp_path):
    day = "2026-12-16"
    report = fetch_historical_sessions(
        archive_root=tmp_path / "expired", cache_root=tmp_path / "cache",
        guard=lambda: True, sessions=[day],
        local_fetch=lambda **kwargs: (_ for _ in ()).throw(AssertionError("no local root")),
        drive_fetch=lambda **kwargs: DriveResult(
            (day,), (LocalArchiveFile(day, "ticks.bin", 5, "a" * 64, tmp_path / "cached"),),
        ),
    )
    assert report.complete
    assert report.sessions[0].source == "drive"


def test_unified_fetch_rejects_unhashable_date_before_io(tmp_path):
    with pytest.raises(ValueError, match="invalid ISO session date"):
        fetch_historical_sessions(
            archive_root=tmp_path, cache_root=tmp_path / "cache",
            guard=lambda: True, sessions=[["2026-12-16"]],
        )

def test_handoff_rehashes_opaque_bytes_and_rejects_tampering(tmp_path):
    path = tmp_path / "ticks.bin"
    path.write_bytes(b"valid")
    part = LocalArchiveFile("2026-12-16", "ticks.bin", 5, hashlib.sha256(b"valid").hexdigest(), path)
    report = HistoricalFetchReport((HistoricalSession("2026-12-16", "local", (part,)),), (), False, ("2026-12-16",))
    assert read_verified_historical_file(
        report, session="2026-12-16", name="ticks.bin",
        max_bytes=5, guard=lambda: True,
    ) == b"valid"
    path.write_bytes(b"wrong")
    with pytest.raises(ValueError, match="checksum"):
        read_verified_historical_file(
            report, session="2026-12-16", name="ticks.bin",
            max_bytes=5, guard=lambda: True,
        )


def test_handoff_enforces_memory_limit_and_backup_guard(tmp_path):
    path = tmp_path / "ticks.bin"
    path.write_bytes(b"valid")
    part = LocalArchiveFile("2026-12-16", "ticks.bin", 5, hashlib.sha256(b"valid").hexdigest(), path)
    report = HistoricalFetchReport((HistoricalSession("2026-12-16", "local", (part,)),), (), False, ("2026-12-16",))
    with pytest.raises(ValueError, match="limit"):
        read_verified_historical_file(
            report, session="2026-12-16", name="ticks.bin",
            max_bytes=4, guard=lambda: True,
        )
    with pytest.raises(RuntimeError, match="backup guard"):
        read_verified_historical_file(
            report, session="2026-12-16", name="ticks.bin",
            max_bytes=5, guard=lambda: False,
        )


def test_unified_fetch_preserves_both_source_errors(tmp_path):
    local = LocalDataFetchResult((), (), (("2026-12-16", "ArchiveIntegrityError"),), False)
    report = fetch_historical_sessions(
        archive_root=tmp_path, cache_root=tmp_path / "cache",
        guard=lambda: True, sessions=["2026-12-16"],
        local_fetch=lambda **kwargs: local,
        drive_fetch=lambda **kwargs: DriveResult((), failed=(("2026-12-16", "not on Drive"),)),
    )
    assert not report.complete
    assert "local: ArchiveIntegrityError" in report.failed[0][1]
    assert "drive: not on Drive" in report.failed[0][1]

def test_unified_fetch_rejects_unsafe_instrument_before_source_access(tmp_path):
    def forbidden(**kwargs):
        raise AssertionError("invalid instrument must not access archives")
    with pytest.raises(ValueError, match="instrument"):
        fetch_historical_sessions(
            archive_root=tmp_path, cache_root=tmp_path / "cache",
            guard=lambda: True, sessions=["2026-12-16"],
            instrument="../unsafe", local_fetch=forbidden, drive_fetch=forbidden,
        )

def test_handoff_rejects_partial_report_even_when_one_day_verified(tmp_path):
    path = tmp_path / "ticks.bin"
    path.write_bytes(b"valid")
    part = LocalArchiveFile("2026-12-16", "ticks.bin", 5, hashlib.sha256(b"valid").hexdigest(), path)
    partial = HistoricalFetchReport(
        (HistoricalSession("2026-12-16", "local", (part,)),),
        (("2026-12-17", "unavailable"),), False,
        ("2026-12-16", "2026-12-17"),
    )
    with pytest.raises(RuntimeError, match="report incomplete"):
        read_verified_historical_file(
            partial, session="2026-12-16", name="ticks.bin",
            max_bytes=5, guard=lambda: True,
        )
