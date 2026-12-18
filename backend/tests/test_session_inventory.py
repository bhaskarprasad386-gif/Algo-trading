"""Read-only session discovery tests; never contact Google Drive."""
import json
import subprocess

import pytest

from app.backtesting.session_inventory import (
    InventoryDiscoveryError, discover_drive_sessions, discover_local_sessions,
)


def test_local_discovery_filters_invalid_and_symlinks(tmp_path):
    (tmp_path / "2026-12-16").mkdir()
    (tmp_path / "2026-12-17").mkdir()
    (tmp_path / "2026-02-30").mkdir()
    (tmp_path / "2026-12-18").symlink_to(tmp_path / "2026-12-16")
    found = discover_local_sessions(tmp_path)
    assert [x.session for x in found] == ["2026-12-16", "2026-12-17"]
    assert all(not x.verified and not x.complete for x in found)


def test_drive_discovery_is_read_only_and_unverified():
    commands = []
    def runner(cmd, **kwargs):
        commands.append(cmd)
        payload = [
            {"Name": "2026-12-16", "IsDir": True},
            {"Name": "2026-12-17", "IsDir": True},
            {"Name": "2026-12-17", "IsDir": True},
            {"Name": "2026-02-30", "IsDir": True},
            {"Name": "manifest.json", "IsDir": False},
        ]
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
    found = discover_drive_sessions(runner=runner)
    assert [x.session for x in found] == ["2026-12-16", "2026-12-17"]
    assert all(x.source == "drive" and not x.verified for x in found)
    assert commands[0][:2] == ["rclone", "lsjson"]


def test_drive_failure_does_not_claim_empty_inventory():
    def runner(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="offline")
    with pytest.raises(InventoryDiscoveryError):
        discover_drive_sessions(runner=runner)


def test_malformed_drive_inventory_rejected():
    def runner(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout="not-json", stderr="")
    with pytest.raises(InventoryDiscoveryError):
        discover_drive_sessions(runner=runner)


def test_local_missing_root_fails_closed(tmp_path):
    with pytest.raises(InventoryDiscoveryError):
        discover_local_sessions(tmp_path / "missing")
