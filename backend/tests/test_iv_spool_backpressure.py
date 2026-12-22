import pytest

from app.scanner.iv_skew_flip.durable_spool import (
    DurableIVSpool,
    SpoolCapacityError,
)
from app.scanner.iv_skew_flip.spool_projection import (
    stage_iv_projection,
)


def sample(token, timestamp):
    return {
        "token": token,
        "source_timestamp_ns": timestamp,
        "underlying": "NIFTY",
        "expiry": "2026-12-24",
        "strike": 26000.0,
        "option_type": "CE",
        "sampled_at_ns": timestamp,
        "spot_timestamp_ns": timestamp,
        "iv": 15.5,
        "native_iv_capture_digest": "capture-123",
    }


def test_full_spool_rejects_without_source_ack(tmp_path):
    spool = DurableIVSpool(
        str(tmp_path / "capacity.db"),
        max_pending=1,
    )

    ack = []

    stage_iv_projection(
        spool,
        [sample("123", 100)],
        acknowledge_source=lambda: ack.append("first"),
    )

    assert spool.pending_count() == 1
    assert ack == ["first"]

    with pytest.raises(SpoolCapacityError):
        stage_iv_projection(
            spool,
            [sample("456", 200)],
            acknowledge_source=lambda: ack.append("second"),
        )

    assert spool.pending_count() == 1
    assert ack == ["first"]


def test_batch_over_capacity_is_atomic(tmp_path):
    spool = DurableIVSpool(
        str(tmp_path / "atomic.db"),
        max_pending=2,
    )

    ack = []

    with pytest.raises(SpoolCapacityError):
        stage_iv_projection(
            spool,
            [
                sample("123", 100),
                sample("456", 200),
                sample("789", 300),
            ],
            acknowledge_source=lambda: ack.append(True),
        )

    assert spool.pending_count() == 0
    assert ack == []


def test_capacity_snapshot_matches_pending(tmp_path):
    spool = DurableIVSpool(
        str(tmp_path / "health.db"),
        max_pending=2,
    )

    stage_iv_projection(
        spool,
        [sample("123", 100)],
        acknowledge_source=lambda: None,
    )

    health = spool.capacity_snapshot()

    assert health["pending"] == 1
    assert health["max_pending"] == 2
    assert health["remaining"] == 1
    assert health["at_capacity"] is False


def test_duplicate_does_not_consume_extra_capacity(tmp_path):
    spool = DurableIVSpool(
        str(tmp_path / "duplicate.db"),
        max_pending=1,
    )

    payload = sample("123", 100)

    stage_iv_projection(
        spool,
        [payload],
        acknowledge_source=lambda: None,
    )

    stage_iv_projection(
        spool,
        [payload],
        acknowledge_source=lambda: None,
    )

    assert spool.pending_count() == 1
