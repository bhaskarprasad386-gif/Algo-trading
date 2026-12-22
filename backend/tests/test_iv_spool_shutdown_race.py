from threading import Event

import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_worker import (
    IVSpoolDrain,
    IVSpoolWorker,
)


def test_start_cannot_cancel_pending_stop(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "shutdown.db"))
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

    entered = Event()
    release = Event()

    def blocked_commit(batch):
        entered.set()
        assert release.wait(timeout=5)

    worker = IVSpoolWorker(
        IVSpoolDrain(spool, blocked_commit),
        idle_seconds=0.01,
    )

    worker.start()

    try:
        assert entered.wait(timeout=3)
        assert worker.stop(timeout=0.01) is False

        with pytest.raises(
            RuntimeError,
            match="IV_SPOOL_WORKER_STOP_PENDING",
        ):
            worker.start()

        release.set()
        assert worker.stop(timeout=3)
        assert spool.pending_count() == 0

        worker.start()
        assert worker.thread.is_alive()
    finally:
        release.set()
        assert worker.stop(timeout=3)
