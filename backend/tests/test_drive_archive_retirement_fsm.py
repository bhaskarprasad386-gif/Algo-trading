from unittest.mock import patch

import pytest

from app.market_data import drive_archive_retirement_fsm as m


def test_preflight_success_is_manual_only(tmp_path):
    journal = tmp_path / "journal.db"
    with patch.object(m, "inspect_qualification",
                      return_value={"state": "EVIDENCE_MATCHED_READ_ONLY"}), patch.object(
        m, "inspect_staged_roster_v2",
        return_value={"state": "STAGING_REVALIDATED_READ_ONLY"}
    ):
        result = m.preflight(None, None, "drive:archive", "s", "day.sqlite3",
                             None, None, journal)
    assert result == {"state": "READY_FOR_MANUAL_REVIEW", "deletion_allowed": False}


def test_failed_preflight_blocks_and_cannot_reopen(tmp_path):
    journal = tmp_path / "journal.db"
    with patch.object(m, "inspect_qualification",
                      return_value={"state": "EVIDENCE_STALE"}), patch.object(
        m, "inspect_staged_roster_v2",
        return_value={"state": "STAGING_REVALIDATED_READ_ONLY"}
    ):
        result = m.preflight(None, None, "drive:archive", "s", "day.sqlite3",
                             None, None, journal)
    assert result["state"] == "BLOCKED"
    with pytest.raises(ValueError, match="unsafe"):
        m.transition(journal, "s", "day.sqlite3", "EVIDENCE_VERIFIED")


def test_cannot_skip_evidence_verification(tmp_path):
    with pytest.raises(ValueError, match="unsafe"):
        m.transition(tmp_path / "journal.db", "s", "day.sqlite3",
                     "READY_FOR_MANUAL_REVIEW")
