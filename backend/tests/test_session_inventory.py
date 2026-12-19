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


def test_drive_discovery_rejects_duplicate_session_names():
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
    with pytest.raises(InventoryDiscoveryError, match="duplicate session"):
        discover_drive_sessions(runner=runner)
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



def test_drive_discovery_rejects_duplicate_json_keys():
    def runner(cmd, **kwargs):
        return subprocess.CompletedProcess(
            cmd, 0,
            stdout='[{"Name":"2026-12-16","Name":"2026-12-17","IsDir":true}]',
            stderr="",
        )
    with pytest.raises(InventoryDiscoveryError, match="duplicate key"):
        discover_drive_sessions(runner=runner)


def test_drive_discovery_rejects_date_named_non_directory():
    def runner(cmd, **kwargs):
        payload = [{"Name": "2026-12-16", "IsDir": False}]
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
    with pytest.raises(InventoryDiscoveryError, match="not a directory"):
        discover_drive_sessions(runner=runner)


def test_drive_discovery_rejects_nonstandard_json_and_non_text_output():
    def nonstandard(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout='[NaN]', stderr="")
    with pytest.raises(InventoryDiscoveryError, match="non-standard"):
        discover_drive_sessions(runner=nonstandard)

    def missing_output(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=None, stderr="")
    with pytest.raises(InventoryDiscoveryError, match="failed or too large"):
        discover_drive_sessions(runner=missing_output)
