"""Regression tests for the opt-in IV projection durability fence."""
import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool, SpoolCapacityError
from app.scanner.iv_skew_flip.spool_projection import stage_iv_projection


def row(token, timestamp):
    return {
        "token": token, "underlying": "NIFTY", "expiry": "2026-12-24",
        "strike": 26000.0, "option_type": "CE",
        "source_timestamp_ns": timestamp, "spot_timestamp_ns": timestamp,
        "sampled_at_ns": timestamp,
    }


def test_ack_only_after_every_record_is_durable(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db")
    observed = []
    result = stage_iv_projection(
        spool, [row("a", 1), row("b", 2)],
        acknowledge_source=lambda: observed.append(spool.pending_count()),
    )
    assert result.staged == 2
    assert observed == [2]
    assert DurableIVSpool(tmp_path / "spool.db").pending_count() == 2


def test_capacity_failure_does_not_ack_and_retry_is_idempotent(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db", max_pending=1)
    acknowledgements = []
    with pytest.raises(SpoolCapacityError):
        stage_iv_projection(
            spool, [row("a", 1), row("b", 2)],
            acknowledge_source=lambda: acknowledgements.append(True),
        )
    assert acknowledgements == []
    assert spool.pending_count() == 0
    assert stage_iv_projection(
        spool, [row("a", 1)],
        acknowledge_source=lambda: acknowledgements.append(True),
    ).staged == 1
    assert acknowledgements == [True]


def test_ack_failure_keeps_staged_rows_for_retry(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db")
    def fail_ack():
        raise RuntimeError("source unavailable")
    with pytest.raises(RuntimeError, match="source unavailable"):
        stage_iv_projection(spool, [row("a", 1)], acknowledge_source=fail_ack)
    assert spool.pending_count() == 1
    result = stage_iv_projection(spool, [row("a", 1)], acknowledge_source=lambda: None)
    assert result.staged == 0 and result.already_staged == 1


def test_invalid_row_never_acknowledged(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db")
    with pytest.raises(ValueError, match="INVALID_SOURCE_IDENTITY"):
        stage_iv_projection(spool, [row("a", True)], acknowledge_source=lambda: pytest.fail("ack"))


def test_conflicting_identity_aborts_entire_projection(tmp_path):
    from app.scanner.iv_skew_flip.durable_spool import SpoolIdentityConflictError
    spool = DurableIVSpool(tmp_path / "spool.db")
    first = row("a", 1)
    conflicting = dict(first, iv=99.0)
    with pytest.raises(SpoolIdentityConflictError):
        stage_iv_projection(
            spool, [first, conflicting],
            acknowledge_source=lambda: pytest.fail("source ACK before atomic commit"),
        )
    assert spool.pending_count() == 0


def test_replayed_projection_ack_after_durable_restart(tmp_path):
    """A replayed source cursor may ACK only after all identities survive reopen."""
    path = tmp_path / "spool.db"
    initial = DurableIVSpool(path, max_pending=3)
    first = [row("a", 1), row("b", 2)]
    stage_iv_projection(initial, first, acknowledge_source=lambda: None)
    restarted = DurableIVSpool(path, max_pending=3)
    ack_counts = []
    result = stage_iv_projection(
        restarted, first + [row("c", 3)],
        acknowledge_source=lambda: ack_counts.append(restarted.pending_count()),
    )
    assert (result.staged, result.already_staged) == (1, 2)
    assert ack_counts == [3]
    assert DurableIVSpool(path, max_pending=3).pending_count() == 3


def test_replay_capacity_rejection_preserves_preexisting_rows(tmp_path):
    """Capacity rejection must neither ACK nor partially append a replay."""
    path = tmp_path / "spool.db"
    spool = DurableIVSpool(path, max_pending=2)
    stage_iv_projection(spool, [row("a", 1)], acknowledge_source=lambda: None)
    acked = []
    with pytest.raises(SpoolCapacityError):
        stage_iv_projection(
            spool, [row("a", 1), row("b", 2), row("c", 3)],
            acknowledge_source=lambda: acked.append(True),
        )
    assert acked == []
    assert DurableIVSpool(path, max_pending=2).pending_count() == 1
