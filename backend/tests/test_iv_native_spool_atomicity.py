"""Native IV projection must never ACK a failed durable stage."""
import pytest

from app.scanner.iv_skew_flip.durable_spool import (
    DurableIVSpool, SpoolCapacityError, SpoolIdentityConflictError,
)
from app.scanner.iv_skew_flip.spool_projection import stage_iv_projection


def _quote(token, timestamp, iv):
    return {
        "token": token, "source_timestamp_ns": timestamp,
        "underlying": "NIFTY", "expiry": "2026-12-24",
        "option_type": "CE", "strike": 26000.0,
        "spot_timestamp_ns": timestamp, "sampled_at_ns": timestamp,
        "iv": iv, "iv_source": "ANGEL_ONE",
        "native_iv_capture_digest": "native-capture",
    }


def test_capacity_failure_is_atomic_and_source_not_acked(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db", max_pending=1)
    acknowledged = []
    with pytest.raises(SpoolCapacityError):
        stage_iv_projection(
            spool, [_quote("A", 100, 14.0), _quote("B", 101, 15.0)],
            acknowledge_source=lambda: acknowledged.append(True),
        )
    assert acknowledged == []
    assert spool.pending_count() == 0


def test_conflicting_duplicate_is_rejected_without_source_ack(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db")
    acknowledged = []
    stage_iv_projection(
        spool, [_quote("A", 100, 14.0)],
        acknowledge_source=lambda: acknowledged.append("initial"),
    )
    with pytest.raises(SpoolIdentityConflictError):
        stage_iv_projection(
            spool, [_quote("A", 100, 99.0)],
            acknowledge_source=lambda: acknowledged.append("conflict"),
        )
    assert acknowledged == ["initial"]
    assert spool.pending_count() == 1
    assert spool.peek()[0][2]["iv"] == 14.0


def test_source_ack_exception_leaves_durable_record_for_replay(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db")
    def failed_ack():
        raise RuntimeError("SOURCE_ACK_INTERRUPTED")

    with pytest.raises(RuntimeError, match="SOURCE_ACK_INTERRUPTED"):
        stage_iv_projection(
            spool, [_quote("A", 100, 14.0)],
            acknowledge_source=failed_ack,
        )
    assert spool.pending_count() == 1

    acknowledged = []
    result = stage_iv_projection(
        DurableIVSpool(tmp_path / "spool.db"),
        [_quote("A", 100, 14.0)],
        acknowledge_source=lambda: acknowledged.append(True),
    )
    assert (result.staged, result.already_staged) == (0, 1)
    assert acknowledged == [True]
