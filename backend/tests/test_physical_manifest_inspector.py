import json
from types import SimpleNamespace
import pytest

from app.backtesting.physical_archive_inventory import ArchiveCandidate
from app.backtesting.physical_manifest_inspector import (
    ManifestInspectionError, inspect_manifest, inspect_candidates, rclone_manifest_reader,
)

DB = "shared_index_observations_2026_12_17.sqlite3"
ID = "a" * 32
ROOT = f"gdrive:AlgoTrading-Historical/physical-snapshots-v2/{DB}/{ID}"
CANDIDATE = ArchiveCandidate("2026-12-17", "physical-snapshots-v2", DB, ID, ROOT + "/manifest.json")


def manifest():
    return json.dumps({
        "format": "sqlite-physical-v2", "database": DB, "records": 1880471,
        "files": {DB: {"bytes": 8891224064, "sha256": "b" * 64,
                       "remote": ROOT + "/" + DB + ".zst"}},
        "source_quick_check": "ok", "captured_at": "2026-12-17T18:00:00+05:30",
        "compression": "zstd", "level": 3,
    }).encode()


def test_inspection_only_validates_metadata():
    item = inspect_manifest(CANDIDATE, reader=lambda _: manifest())
    assert item.declared_bytes == 8891224064
    assert item.metadata_valid
    assert not item.payload_sha256_verified
    assert not item.session_coverage_verified


def test_manifest_mismatch_is_rejected():
    wrong = ArchiveCandidate("2026-12-18", CANDIDATE.archive_format, DB, ID, CANDIDATE.manifest_remote)
    with pytest.raises(ManifestInspectionError):
        inspect_manifest(wrong, reader=lambda _: manifest())


def test_bounded_inspection_fails_closed():
    with pytest.raises(ManifestInspectionError):
        inspect_candidates([CANDIDATE, CANDIDATE], reader=lambda _: manifest())


def test_oversized_manifest_is_rejected():
    with pytest.raises(ManifestInspectionError):
        inspect_manifest(CANDIDATE, reader=lambda _: b"x" * (1024 * 1024 + 1))


def test_rclone_reader_is_manifest_only():
    calls = []
    def runner(cmd, **kwargs):
        calls.append(cmd)
        return SimpleNamespace(returncode=0, stdout=manifest())
    read = rclone_manifest_reader(runner=runner)
    assert read(CANDIDATE.manifest_remote) == manifest()
    assert calls[0][-2] == "cat"
    with pytest.raises(ManifestInspectionError):
        read("gdrive:other/raw.sqlite3")
