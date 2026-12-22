from time import monotonic, sleep

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_worker import (
    IVSpoolDrain,
    IVSpoolWorker,
)


def wait_until(predicate, timeout=4.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(0.01)
    return predicate()


def test_retry_metrics_and_recovery(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "retry.db"))
    spool.append_batch([
        (
            "123:100",
            {
                "token": "123",
                "source_timestamp_ns": 100,
                "iv": 15.5,
            },
        )
    ])

    attempts = []
    committed = []

    def commit(batch):
        attempts.append(1)
        if len(attempts) <= 2:
            raise RuntimeError("DATABASE_UNAVAILABLE")
        committed.extend(batch)

    worker = IVSpoolWorker(
        IVSpoolDrain(spool, commit),
        idle_seconds=0.05,
    )

    worker.start()

    try:
        assert wait_until(
            lambda: worker.total_failures >= 2
        )
        assert wait_until(
            lambda: spool.pending_count() == 0
        )

        assert worker.total_failures == 2
        assert worker.total_successful_batches == 1
        assert worker.consecutive_failures == 0
        assert worker.last_error is None
        assert worker.retry_delay_seconds == 0.0
        assert len(committed) == 1
    finally:
        assert worker.stop(timeout=3)


def test_persistent_failure_keeps_pending(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "persistent.db"))
    spool.append_batch([
        (
            "456:200",
            {
                "token": "456",
                "source_timestamp_ns": 200,
                "iv": 18.0,
            },
        )
    ])

    def failing_commit(batch):
        raise RuntimeError("DATABASE_UNAVAILABLE")

    worker = IVSpoolWorker(
        IVSpoolDrain(spool, failing_commit),
        idle_seconds=0.05,
    )

    worker.start()

    try:
        assert wait_until(
            lambda: worker.total_failures >= 2
        )

        assert spool.pending_count() == 1
        assert worker.consecutive_failures >= 2
        assert worker.retry_delay_seconds > 0
        assert worker.last_error == "RuntimeError"
    finally:
        assert worker.stop(timeout=3)
