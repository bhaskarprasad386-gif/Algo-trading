from datetime import date, datetime
from unittest.mock import patch
from zoneinfo import ZoneInfo

from app.market_data import drive_archive_readiness as m


def _args():
    ist = ZoneInfo("Asia/Kolkata")
    return dict(ledger=None, catalog=None, remote="drive", stream="s",
                shard="day", qualification_db=None, staging_db=None,
                session_day=date(2026, 12, 15),
                observations=[{"sequence": 1,
                               "observed_at": datetime(2026, 12, 15, 15, 0, tzinfo=ist),
                               "ingested_at": datetime(2026, 12, 15, 15, 1, tzinfo=ist)}],
                now=datetime(2026, 12, 15, 17, 0, tzinfo=ist),
                expected_first=1, expected_last=1, expected_count=1,
                expected_logical_sha256="a" * 64,
                archive_report={"logical_sha256": "a" * 64, "records": 1,
                                "max_sequence": 1})


def test_all_gates_ready_only_for_recovery_test():
    with patch.object(m, "inspect_qualification",
                      return_value={"state": "EVIDENCE_MATCHED_READ_ONLY"}), patch.object(
        m, "inspect_staged_roster_v2",
        return_value={"state": "STAGING_REVALIDATED_READ_ONLY"}
    ):
        result = m.audit_archive_readiness(**_args())
    assert result["state"] == "READY_FOR_RECOVERY_TEST"
    assert result["recovery_test_verified"] is False
    assert result["deletion_allowed"] is False


def test_missing_cloud_evidence_blocks_without_roster_read():
    with patch.object(m, "inspect_qualification",
                      return_value={"state": "EVIDENCE_STALE"}), patch.object(
        m, "inspect_staged_roster_v2"
    ) as roster:
        result = m.audit_archive_readiness(**_args())
    assert result["state"] == "BLOCKED_CLOUD"
    roster.assert_not_called()


def test_bad_coverage_short_circuits_before_cloud():
    args = _args()
    args["expected_last"] = 2
    with patch.object(m, "inspect_qualification") as cloud:
        result = m.audit_archive_readiness(**args)
    assert result["state"] == "BLOCKED_COVERAGE"
    cloud.assert_not_called()


def test_before_close_blocks_without_remote_access():
    args = _args()
    args["now"] = datetime(2026, 12, 15, 15, 40, tzinfo=ZoneInfo("Asia/Kolkata"))
    with patch.object(m, "inspect_qualification") as cloud:
        result = m.audit_archive_readiness(**args)
    assert result["state"] == "BLOCKED_SESSION"
    cloud.assert_not_called()
