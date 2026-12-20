import json
from types import SimpleNamespace
import pytest
from app.backtesting.physical_archive_inventory import (
    ArchiveDiscoveryError, discover_physical_manifests, parse_physical_inventory,
)

DB = "shared_index_observations_2026_12_17.sqlite3"
SNAP = "a" * 32


def test_nested_drive_layout_discovery_unverified():
    data = [{"Path": f"physical-snapshots-v2/{DB}/{SNAP}/manifest.json", "IsDir": False}]
    result = parse_physical_inventory(json.dumps(data))
    assert len(result) == 1
    assert result[0].session == "2026-12-17"
    assert result[0].verified is False
    assert result[0].manifest_remote.endswith("/manifest.json")


def test_no_date_folder_required():
    assert parse_physical_inventory("[]") == ()


def test_duplicate_manifest_fails_closed():
    entry = {"Path": f"physical-snapshots-v2/{DB}/{SNAP}/manifest.json", "IsDir": False}
    with pytest.raises(ArchiveDiscoveryError):
        parse_physical_inventory(json.dumps([entry, entry]))


def test_malformed_date_fails_closed():
    data = [{"Path": f"physical-snapshots-v2/shared_index_observations_2026_02_30.sqlite3/{SNAP}/manifest.json"}]
    with pytest.raises(ArchiveDiscoveryError):
        parse_physical_inventory(json.dumps(data))


def test_recursive_remote_listing_both_versions():
    calls = []
    def runner(cmd, **kwargs):
        calls.append(cmd)
        return SimpleNamespace(returncode=0, stdout=json.dumps([
            {"Path": f"{DB}/{SNAP}/manifest.json", "IsDir": False}
        ]))
    result = discover_physical_manifests(runner=runner)
    assert len(result) == 2
    assert len(calls) == 2
    assert all("--files-only" in c and "--recursive" in c for c in calls)


def test_remote_failure_not_treated_as_empty_archive():
    def runner(cmd, **kwargs):
        return SimpleNamespace(returncode=1, stdout="")
    with pytest.raises(ArchiveDiscoveryError):
        discover_physical_manifests(runner=runner)
