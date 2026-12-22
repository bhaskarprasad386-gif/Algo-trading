import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_worker import IVSpoolDrain


def make_spool(tmp_path):
    return DurableIVSpool(str(tmp_path / "recovery.db"))


def stage(spool):
    spool.append_batch([
        (
            "123:100",
            {
                "token": "123",
                "source_timestamp_ns": 100,
                "iv": 15.5,
                "native_iv_capture_digest": "capture-123",
            },
        )
    ])


def test_commit_failure_preserves_pending_rows(tmp_path):
    spool = make_spool(tmp_path)
    stage(spool)

    def failing_commit(batch):
        raise RuntimeError("DATABASE_UNAVAILABLE")

    drain = IVSpoolDrain(spool, failing_commit)

    with pytest.raises(RuntimeError, match="DATABASE_UNAVAILABLE"):
        drain.drain_once()

    assert spool.pending_count() == 1


def test_restart_replays_pending_rows(tmp_path):
    spool = make_spool(tmp_path)
    stage(spool)

    def failing_commit(batch):
        raise RuntimeError("DATABASE_UNAVAILABLE")

    first = IVSpoolDrain(spool, failing_commit)

    with pytest.raises(RuntimeError):
        first.drain_once()

    # Simulate a new process reopening the same durable database.
    reopened = make_spool(tmp_path)
    committed = []

    def successful_commit(batch):
        committed.extend(batch)

    recovered = IVSpoolDrain(reopened, successful_commit)
    result = recovered.drain_once()

    assert result.attempted == 1
    assert result.acknowledged == 1
    assert reopened.pending_count() == 0
    assert committed[0]["payload"]["iv"] == 15.5
    assert (
        committed[0]["payload"]["native_iv_capture_digest"]
        == "capture-123"
    )


def test_empty_recovery_does_not_commit(tmp_path):
    spool = make_spool(tmp_path)

    calls = []

    drain = IVSpoolDrain(
        spool,
        lambda batch: calls.append(batch),
    )

    result = drain.drain_once()

    assert result.attempted == 0
    assert result.acknowledged == 0
    assert calls == []
