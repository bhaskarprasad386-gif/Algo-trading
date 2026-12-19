from pathlib import Path
import pytest

from app.backtesting.multi_session_prepare import PreparationReport, PreparedSession
from app.backtesting.routed_timeline_preflight import preflight_routed_timeline
from app.backtesting.verified_replay_router import VPTX_MAILBOX


def test_incomplete_preparation_never_runnable():
    report = PreparationReport((), (("2026-12-16", "unavailable"),), None)
    result = preflight_routed_timeline(report, source_kinds={}, guard=lambda: True)
    assert not result.complete and result.sessions == ()


def test_source_kind_must_cover_every_session(tmp_path):
    report = PreparationReport(
        (PreparedSession("2026-12-16", "drive", tmp_path, 1, 12),),
        (), "2026-12-16")
    with pytest.raises(ValueError):
        preflight_routed_timeline(report, source_kinds={}, guard=lambda: True)


def test_backup_guard_defers_without_partial_replay(tmp_path):
    report = PreparationReport(
        (PreparedSession("2026-12-16", "drive", tmp_path, 1, 12),),
        (), "2026-12-16")
    result = preflight_routed_timeline(
        report, source_kinds={"2026-12-16": VPTX_MAILBOX},
        guard=lambda: False)
    assert not result.complete and not result.sessions


def test_reject_duplicate_session(tmp_path):
    session = PreparedSession("2026-12-16", "drive", tmp_path, 1, 12)
    report = PreparationReport((session, session), (), session.session)
    with pytest.raises(ValueError):
        preflight_routed_timeline(
            report, source_kinds={session.session: VPTX_MAILBOX},
            guard=lambda: True)
