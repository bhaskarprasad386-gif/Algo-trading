"""Read-only transport tests; no real Drive or VPS access."""
import hashlib
import json
import subprocess

import pytest

from app.backtesting.archive_integrity import ArchiveIntegrityError
from app.backtesting.drive_replay_fetch import DriveReplayFetcher, resolve_drive_session
from app.backtesting.verified_replay_cache import CacheDeferred, VerifiedReplayCache


def test_drive_fetch_and_cache_hit(tmp_path):
    payload = b"archived ticks"
    manifest = json.dumps({"version": 1, "session": "2026-12-16", "parts": [
        {"name": "part.gz", "bytes": len(payload),
         "sha256": hashlib.sha256(payload).hexdigest()}]}).encode()
    calls = []

    def runner(cmd, **kwargs):
        calls.append(cmd)
        assert cmd[:3] == ["rclone", "copyto", "--"]
        assert cmd[3].startswith("gdrive:AlgoTrading-Historical/2026-12-16/")
        with open(cmd[4], "wb") as output:
            output.write(manifest if cmd[3].endswith("manifest.json") else payload)
        return subprocess.CompletedProcess(cmd, 0)

    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    fetcher = DriveReplayFetcher(runner=runner)
    first = resolve_drive_session(cache, session="2026-12-16",
                                  instrument="NIFTY", guard=lambda: True,
                                  fetcher=fetcher)
    second = resolve_drive_session(cache, session="2026-12-16",
                                   instrument="NIFTY", guard=lambda: True,
                                   fetcher=fetcher)
    assert first.cache_hit is False
    assert second.cache_hit is True
    assert len(calls) == 2


def test_backup_guard_prevents_rclone(tmp_path):
    calls = []
    def runner(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)
    with pytest.raises(CacheDeferred):
        resolve_drive_session(VerifiedReplayCache(tmp_path, min_free_bytes=0),
                              session="2026-12-16", instrument="BANKNIFTY",
                              guard=lambda: False, fetcher=DriveReplayFetcher(runner=runner))
    assert not calls


def test_corrupt_drive_part_never_published(tmp_path):
    payload = b"expected"
    manifest = json.dumps({"version": 1, "session": "2026-12-16", "parts": [
        {"name": "part.gz", "bytes": len(payload),
         "sha256": hashlib.sha256(payload).hexdigest()}]}).encode()
    def runner(cmd, **kwargs):
        with open(cmd[4], "wb") as output:
            output.write(manifest if cmd[3].endswith("manifest.json") else b"corrupt!")
        return subprocess.CompletedProcess(cmd, 0)
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    with pytest.raises(ArchiveIntegrityError):
        resolve_drive_session(cache, session="2026-12-16", instrument="NIFTY",
                              guard=lambda: True, fetcher=DriveReplayFetcher(runner=runner))
    assert not (tmp_path / "NIFTY-2026-12-16").exists()


def test_missing_guard_rejected(tmp_path):
    with pytest.raises(ValueError, match="guard"):
        resolve_drive_session(VerifiedReplayCache(tmp_path), session="2026-12-16",
                              instrument="NIFTY", guard=None)


def test_operator_selected_instrument_identifier_is_supported(tmp_path):
    payload = b"archived ticks"
    manifest = json.dumps({"version": 1, "session": "2026-12-16", "parts": [
        {"name": "part.gz", "bytes": len(payload),
         "sha256": hashlib.sha256(payload).hexdigest()}]}).encode()
    def runner(cmd, **kwargs):
        with open(cmd[4], "wb") as output:
            output.write(manifest if cmd[3].endswith("manifest.json") else payload)
        return subprocess.CompletedProcess(cmd, 0)
    entry = resolve_drive_session(
        VerifiedReplayCache(tmp_path, min_free_bytes=0), session="2026-12-16",
        instrument="FINNIFTY", guard=lambda: True,
        fetcher=DriveReplayFetcher(runner=runner),
    )
    assert entry.session == "2026-12-16"
    assert entry.path.name == "FINNIFTY-2026-12-16"


def test_unsafe_instrument_identifier_rejected(tmp_path):
    with pytest.raises(ValueError, match="instrument"):
        resolve_drive_session(VerifiedReplayCache(tmp_path), session="2026-12-16",
                              instrument="../NIFTY", guard=lambda: True)



def test_oversized_downloaded_manifest_is_rejected_before_parts(tmp_path):
    calls = []

    def runner(cmd, **kwargs):
        calls.append(cmd[3])
        with open(cmd[4], "wb") as output:
            output.write(b" " * (1024 * 1024 + 1))
        return subprocess.CompletedProcess(cmd, 0)

    cache = VerifiedReplayCache(tmp_path, min_free_bytes=0)
    with pytest.raises(ArchiveIntegrityError, match="too large"):
        resolve_drive_session(
            cache, session="2026-12-16", instrument="NIFTY",
            guard=lambda: True, fetcher=DriveReplayFetcher(runner=runner),
        )
    assert len(calls) == 1
    assert calls[0].endswith("/manifest.json")
    assert not (tmp_path / "NIFTY-2026-12-16").exists()


def test_downloaded_manifest_symlink_is_rejected(tmp_path):
    outside = tmp_path / "outside.json"
    outside.write_text(json.dumps({
        "version": 1, "session": "2026-12-16",
        "parts": [{"name": "part.gz", "bytes": 4,
                   "sha256": hashlib.sha256(b"data").hexdigest()}],
    }))

    def runner(cmd, **kwargs):
        if cmd[3].endswith("/manifest.json"):
            import os
            os.symlink(outside, cmd[4])
        return subprocess.CompletedProcess(cmd, 0)

    cache = VerifiedReplayCache(tmp_path / "cache", min_free_bytes=0)
    with pytest.raises(ArchiveIntegrityError, match="safely open"):
        resolve_drive_session(
            cache, session="2026-12-16", instrument="NIFTY",
            guard=lambda: True, fetcher=DriveReplayFetcher(runner=runner),
        )
    assert not (tmp_path / "cache" / "NIFTY-2026-12-16").exists()


def test_insufficient_disk_space_stops_before_part_download(tmp_path, monkeypatch):
    payload = b"archived ticks"
    manifest = json.dumps({"version": 1, "session": "2026-12-16", "parts": [
        {"name": "part.gz", "bytes": len(payload),
         "sha256": hashlib.sha256(payload).hexdigest()}]}).encode()
    calls = []

    def runner(cmd, **kwargs):
        calls.append(cmd[3])
        with open(cmd[4], "wb") as output:
            output.write(manifest if cmd[3].endswith("manifest.json") else payload)
        return subprocess.CompletedProcess(cmd, 0)

    usage = type("Usage", (), {"total": 1000, "used": 950, "free": 50})()
    monkeypatch.setattr("app.backtesting.drive_replay_fetch.shutil.disk_usage",
                        lambda _path: usage)
    cache = VerifiedReplayCache(tmp_path, min_free_bytes=100)
    with pytest.raises(CacheDeferred, match="insufficient free space"):
        resolve_drive_session(
            cache, session="2026-12-16", instrument="NIFTY",
            guard=lambda: True, fetcher=DriveReplayFetcher(runner=runner),
        )
    assert len(calls) == 1
    assert calls[0].endswith("/manifest.json")
    assert not (tmp_path / "NIFTY-2026-12-16").exists()
