import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_integration import (
    DurableIVHistoryPipeline,
)


def test_staging_does_not_commit_destination(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "iv.db"))

    destination_calls = []

    def session_factory():
        destination_calls.append(True)
        raise AssertionError("Destination must not be opened during staging")

    pipeline = DurableIVHistoryPipeline(
        spool=spool,
        session_factory=session_factory,
    )

    source_acks = []

    pipeline.stage(
        [{
            "token": "123",
            "source_timestamp_ns": 100,
            "iv_source": "ANGEL_ONE",
        }],
        acknowledge_source=lambda: source_acks.append(True),
    )

    assert spool.pending_count() == 1
    assert source_acks == [True]
    assert destination_calls == []


def test_failed_staging_never_acknowledges_source(tmp_path):
    spool = DurableIVSpool(
        str(tmp_path / "iv.db"),
        max_pending=1,
    )

    pipeline = DurableIVHistoryPipeline(
        spool=spool,
        session_factory=lambda: None,
    )

    pipeline.stage(
        [{"token": "123", "source_timestamp_ns": 100}],
        acknowledge_source=lambda: None,
    )

    source_acks = []

    with pytest.raises(Exception):
        pipeline.stage(
            [{"token": "456", "source_timestamp_ns": 200}],
            acknowledge_source=lambda: source_acks.append(True),
        )

    assert source_acks == []
    assert spool.pending_count() == 1
