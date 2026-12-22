from dataclasses import dataclass

import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_integration import (
    DurableIVHistoryPipeline,
    observation_payload,
)


@dataclass
class Sample:
    token: str
    source_timestamp_ns: int
    native_iv_capture_digest: str
    iv_source: str


def test_native_iv_metadata_preserved():
    payload = observation_payload(
        Sample("123", 100, "digest-abc", "ANGEL_ONE")
    )
    assert payload["native_iv_capture_digest"] == "digest-abc"
    assert payload["iv_source"] == "ANGEL_ONE"


def test_invalid_identity_rejected():
    with pytest.raises(ValueError):
        observation_payload({
            "token": "123",
            "source_timestamp_ns": 0,
        })


def test_source_ack_only_after_durable_stage(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "iv.db"))
    pipeline = DurableIVHistoryPipeline(
        spool=spool,
        session_factory=lambda: None,
    )

    acknowledged = []

    pipeline.stage(
        [{
            "token": "123",
            "source_timestamp_ns": 100,
            "native_iv_capture_digest": "abc",
        }],
        acknowledge_source=lambda: acknowledged.append(True),
    )

    assert acknowledged == [True]
    assert spool.pending_count() == 1


def test_duplicate_replay_is_idempotent(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "iv.db"))
    pipeline = DurableIVHistoryPipeline(
        spool=spool,
        session_factory=lambda: None,
    )

    row = {
        "token": "123",
        "source_timestamp_ns": 100,
    }

    pipeline.stage([row], acknowledge_source=lambda: None)
    pipeline.stage([row], acknowledge_source=lambda: None)

    assert spool.pending_count() == 1


def test_worker_not_started_automatically(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "iv.db"))
    pipeline = DurableIVHistoryPipeline(
        spool=spool,
        session_factory=lambda: None,
    )

    assert pipeline.health()["worker_running"] is False
