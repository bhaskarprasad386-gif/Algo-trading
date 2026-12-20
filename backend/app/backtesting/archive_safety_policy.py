"""Immutable evidence and fail-closed retention eligibility for historical archives.

Pure policy: no file removal, broker, Telegram, subprocess, or Drive mutation.
Operational integration must obtain independent, trusted signed/controlled evidence.
"""
from __future__ import annotations
from dataclasses import dataclass
from enum import Enum
from typing import Mapping


class EvidenceError(ValueError):
    pass


class ArchiveState(str, Enum):
    DISCOVERED = "DISCOVERED"
    UPLOADED = "UPLOADED"
    INTEGRITY_VERIFIED = "INTEGRITY_VERIFIED"
    DATABASE_VERIFIED = "DATABASE_VERIFIED"
    COVERAGE_QUALIFIED = "COVERAGE_QUALIFIED"


@dataclass(frozen=True)
class ArchiveEvidence:
    session: str
    archive_id: str
    manifest_sha256: str
    remote_readback_verified: bool
    sqlite_consistent: bool
    coverage_qualified: bool
    expected_instruments_present: bool
    durable_receipt_verified: bool
    restore_test_verified: bool
    consumer_handoff_verified: bool
    recorder_detached: bool
    archive_reader_idle: bool
    source_identity_unchanged: bool

    def state(self) -> ArchiveState:
        if self.coverage_qualified and self.expected_instruments_present and self.sqlite_consistent and self.remote_readback_verified:
            return ArchiveState.COVERAGE_QUALIFIED
        if self.sqlite_consistent and self.remote_readback_verified:
            return ArchiveState.DATABASE_VERIFIED
        if self.remote_readback_verified:
            return ArchiveState.INTEGRITY_VERIFIED
        return ArchiveState.DISCOVERED


REQUIRED_RETENTION_PROOFS = (
    "remote_readback_verified", "sqlite_consistent", "coverage_qualified",
    "expected_instruments_present", "durable_receipt_verified",
    "restore_test_verified", "consumer_handoff_verified", "recorder_detached",
    "archive_reader_idle", "source_identity_unchanged",
)


@dataclass(frozen=True)
class RetentionDecision:
    eligible: bool
    missing_proofs: tuple[str, ...]
    reason: str


def retention_preflight(evidence: ArchiveEvidence, *, live_backend_inactive: bool,
                        owner_lock_exclusive: bool, off_market_window: bool) -> RetentionDecision:
    """Only a preflight; deletion must recheck all evidence under the owner lock."""
    if not isinstance(evidence, ArchiveEvidence):
        raise EvidenceError("typed evidence required")
    missing = tuple(name for name in REQUIRED_RETENTION_PROOFS
                    if getattr(evidence, name) is not True)
    runtime = (
        ("live_backend_inactive", live_backend_inactive),
        ("owner_lock_exclusive", owner_lock_exclusive),
        ("off_market_window", off_market_window),
    )
    missing += tuple(name for name, value in runtime if value is not True)
    return RetentionDecision(not missing, missing,
                             "PRECHECK_ONLY_REVERIFY_BEFORE_UNLINK" if not missing
                             else "RETENTION_BLOCKED")


def operational_status(evidence: ArchiveEvidence) -> Mapping[str, object]:
    """Data for a future operational notifier; never claim delivery or full coverage."""
    state = evidence.state()
    return {
        "session": evidence.session,
        "archive_id": evidence.archive_id,
        "archive_state": state.value,
        "remote_readback_verified": evidence.remote_readback_verified,
        "session_coverage_qualified": evidence.coverage_qualified and evidence.expected_instruments_present,
        "restore_test_verified": evidence.restore_test_verified,
        "notification_sent": False,
    }
