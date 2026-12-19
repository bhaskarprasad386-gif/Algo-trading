import json
import pytest

from app.backtesting.physical_archive_adapter import (
    PhysicalArchiveError, parse_physical_snapshot,
)
from app.backtesting.archive_safety_policy import (
    ArchiveEvidence, retention_preflight, operational_status,
)

DB = "shared_index_observations_2026_12_17.sqlite3"
ROOT = f"gdrive:AlgoTrading-Historical/physical-snapshots-v2/{DB}/" + "a" * 32
MANIFEST = ROOT + "/manifest.json"


def manifest():
    return {
        "format": "sqlite-physical-v2", "database": DB, "records": 1880471,
        "files": {
            DB: {
                "bytes": 8891224064, "sha256": "a" * 64,
                "remote": ROOT + "/" + DB + ".zst",
            }
        },
        "source_quick_check": "ok",
        "captured_at": "2026-12-17T18:00:00+05:30",
        "compression": "zstd", "level": 3,
    }


def parse(data, remote=MANIFEST):
    return parse_physical_snapshot(json.dumps(data).encode(), manifest_remote=remote)


def test_large_physical_v2_metadata_is_supported_without_download():
    obj = parse(manifest())
    assert obj.session == "2026-12-17"
    assert obj.components[0].uncompressed_bytes == 8891224064
    assert obj.records == 1880471


@pytest.mark.parametrize("change", [
    lambda d: d["files"][DB].update(remote="gdrive:elsewhere/file.zst"),
    lambda d: d["files"][DB].update(sha256="bad"),
    lambda d: d.update(records=0),
    lambda d: d.update(source_quick_check="not-ok"),
    lambda d: d.update(extra="unexpected"),
])
def test_reject_invalid_physical_metadata(change):
    d = manifest()
    change(d)
    with pytest.raises(PhysicalArchiveError):
        parse(d)


def test_reject_duplicate_json_keys():
    raw = json.dumps(manifest()).replace('"records": 1880471', '"records": 1, "records": 1880471')
    with pytest.raises(PhysicalArchiveError):
        parse_physical_snapshot(raw.encode(), manifest_remote=MANIFEST)


def test_reject_untrusted_path():
    with pytest.raises(PhysicalArchiveError):
        parse(manifest(), remote="gdrive:AlgoTrading-Historical/2026-12-17/manifest.json")


def evidence(**overrides):
    kwargs = dict(session="2026-12-17", archive_id="snapshot", manifest_sha256="a"*64)
    kwargs.update({key: True for key in (
        "remote_readback_verified", "sqlite_consistent", "coverage_qualified",
        "expected_instruments_present", "durable_receipt_verified",
        "restore_test_verified", "consumer_handoff_verified", "recorder_detached",
        "archive_reader_idle", "source_identity_unchanged",
    )})
    kwargs.update(overrides)
    return ArchiveEvidence(**kwargs)


def test_retention_blocks_missing_coverage():
    d = retention_preflight(evidence(coverage_qualified=False),
                            live_backend_inactive=True, owner_lock_exclusive=True,
                            off_market_window=True)
    assert not d.eligible
    assert "coverage_qualified" in d.missing_proofs


def test_retention_blocks_active_backend_and_unknown_lock():
    d = retention_preflight(evidence(), live_backend_inactive=False,
                            owner_lock_exclusive=None, off_market_window=True)
    assert not d.eligible
    assert "owner_lock_exclusive" in d.missing_proofs


def test_positive_preflight_is_not_deletion_authorization():
    d = retention_preflight(evidence(), live_backend_inactive=True,
                            owner_lock_exclusive=True, off_market_window=True)
    assert d.eligible
    assert d.reason == "PRECHECK_ONLY_REVERIFY_BEFORE_UNLINK"


def test_operational_status_never_claims_notification():
    status = operational_status(evidence(coverage_qualified=False))
    assert status["notification_sent"] is False
    assert status["session_coverage_qualified"] is False
