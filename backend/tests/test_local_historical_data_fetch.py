import hashlib
import json

import pytest

from app.backtesting.local_historical_data_fetch import fetch_local_historical_data


def make_archive(root, day="2026-12-16", payload=b"ticks"):
    folder = root / day
    folder.mkdir()
    (folder / "ticks.bin").write_bytes(payload)
    (folder / "manifest.json").write_text(json.dumps({
        "version": 1, "session": day,
        "parts": [{"name": "ticks.bin", "bytes": len(payload),
                   "sha256": hashlib.sha256(payload).hexdigest()}],
    }))
    return folder


def test_local_fetch_only_returns_verified_files(tmp_path):
    make_archive(tmp_path)
    result = fetch_local_historical_data(archive_root=tmp_path, guard=lambda: True)
    assert result.complete
    assert result.verified_sessions == ("2026-12-16",)
    assert [(item.name, item.bytes) for item in result.files] == [("ticks.bin", 5)]


def test_local_fetch_rejects_corruption_without_publishing_files(tmp_path):
    folder = make_archive(tmp_path)
    (folder / "ticks.bin").write_bytes(b"wrong")
    result = fetch_local_historical_data(archive_root=tmp_path, guard=lambda: True)
    assert not result.complete
    assert result.files == ()
    assert result.failed_sessions[0][0] == "2026-12-16"


def test_local_fetch_busy_guard_does_not_discover(tmp_path):
    result = fetch_local_historical_data(archive_root=tmp_path / "missing", guard=lambda: False)
    assert result.deferred
    assert result.verified_sessions == ()


def test_local_fetch_rejects_extra_unlisted_file(tmp_path):
    folder = make_archive(tmp_path)
    (folder / "extra").write_bytes(b"unexpected")
    result = fetch_local_historical_data(archive_root=tmp_path, guard=lambda: True)
    assert not result.complete
    assert result.files == ()


def test_local_fetch_rejects_reversed_date_range_before_io(tmp_path):
    with pytest.raises(ValueError, match="start is after end"):
        fetch_local_historical_data(
            archive_root=tmp_path / "missing", guard=lambda: True,
            start="2026-12-18", end="2026-12-16",
        )


def test_local_fetch_midrun_guard_never_publishes_unverified_day(tmp_path):
    make_archive(tmp_path)
    states = iter((True, True, False))
    result = fetch_local_historical_data(
        archive_root=tmp_path, guard=lambda: next(states),
    )
    assert result.deferred
    assert result.verified_sessions == ()
    assert result.files == ()

def test_local_fetch_defers_if_backup_starts_during_hashing(tmp_path):
    make_archive(tmp_path, payload=b"x" * (2 * 1024 * 1024))
    # initial guard, per-session guard, then first chunk guard;
    # subsequent chunk guard detects a newly active backup.
    checks = iter((True, True, True, False))
    result = fetch_local_historical_data(
        archive_root=tmp_path, guard=lambda: next(checks),
    )
    assert result.deferred
    assert result.verified_sessions == ()
    assert result.files == ()
