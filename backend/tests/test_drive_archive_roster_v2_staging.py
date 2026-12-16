from unittest.mock import patch

import pytest

from app.market_data import drive_archive_roster_v2_staging as m


def _snapshot(digest="a" * 64):
    return {"snapshot": {"schema_version": 2, "stream": "s", "entries": []},
            "snapshot_sha256": digest, "deletion_allowed": False}


def test_stage_survives_reopen_and_revalidates(tmp_path):
    db = tmp_path / "stage.db"
    with patch.object(m, "build_roster_v2_snapshot", return_value=_snapshot()), patch.object(
        m, "verify_roster_v2_snapshot",
        return_value={"snapshot_sha256": "a" * 64, "deletion_allowed": False}
    ):
        first = m.stage_roster_v2(None, None, "s", db)
        again = m.stage_roster_v2(None, None, "s", db)
        recovered = m.inspect_staged_roster_v2(None, None, "s", db)
    assert first == again
    assert recovered["state"] == "STAGING_REVALIDATED_READ_ONLY"
    assert recovered["deletion_allowed"] is False


def test_conflicting_snapshot_fails_without_overwrite(tmp_path):
    db = tmp_path / "stage.db"
    with patch.object(m, "build_roster_v2_snapshot", return_value=_snapshot()), patch.object(
        m, "verify_roster_v2_snapshot", return_value={"snapshot_sha256": "a" * 64}
    ):
        m.stage_roster_v2(None, None, "s", db)
    with patch.object(m, "build_roster_v2_snapshot", return_value=_snapshot("b" * 64)), patch.object(
        m, "verify_roster_v2_snapshot", return_value={"snapshot_sha256": "b" * 64}
    ):
        with pytest.raises(ValueError, match="conflicts"):
            m.stage_roster_v2(None, None, "s", db)


def test_missing_database_fails_closed(tmp_path):
    result = m.inspect_staged_roster_v2(None, None, "s", tmp_path / "missing")
    assert result == {"state": "STAGING_MISSING", "deletion_allowed": False}
