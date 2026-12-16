"""Read-only coordinated archive readiness audit.

No archive, source roster, cloud object or retirement journal is modified.
The report is diagnostic and can never authorize source-file deletion.
"""
from .drive_archive_session_finalization import assess_session_finalization
from .drive_archive_coverage import verify_sequence_coverage
from .drive_archive_evidence_v2 import inspect_qualification
from .drive_archive_roster_v2_staging import inspect_staged_roster_v2


def audit_archive_readiness(*, ledger, catalog, remote, stream, shard,
                            qualification_db, staging_db, session_day,
                            observations, now, expected_first, expected_last,
                            expected_count=None, expected_logical_sha256=None,
                            archive_report=None):
    checks = {}
    session = assess_session_finalization(session_day, observations, now)
    checks["session"] = session["state"]
    if session["state"] != "SESSION_QUIET_FOR_REVIEW":
        return {"state": "BLOCKED_SESSION", "checks": checks, "deletion_allowed": False}
    coverage = verify_sequence_coverage(
        observations, expected_first, expected_last,
        expected_count=expected_count,
        expected_logical_sha256=expected_logical_sha256,
        archive_report=archive_report,
    )
    checks["coverage"] = coverage["state"]
    if coverage["state"] != "SEQUENCE_COVERAGE_VERIFIED_READ_ONLY":
        return {"state": "BLOCKED_COVERAGE", "checks": checks, "deletion_allowed": False}
    cloud = inspect_qualification(ledger, catalog, remote, stream, shard, qualification_db)
    checks["cloud"] = cloud["state"]
    if cloud["state"] != "EVIDENCE_MATCHED_READ_ONLY":
        return {"state": "BLOCKED_CLOUD", "checks": checks, "deletion_allowed": False}
    roster = inspect_staged_roster_v2(ledger, catalog, stream, staging_db)
    checks["roster"] = roster["state"]
    if roster["state"] != "STAGING_REVALIDATED_READ_ONLY":
        return {"state": "BLOCKED_ROSTER", "checks": checks, "deletion_allowed": False}
    return {"state": "READY_FOR_RECOVERY_TEST", "checks": checks,
            "recovery_test_verified": False, "deletion_allowed": False}
