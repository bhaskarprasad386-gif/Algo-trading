from threading import Event
from time import monotonic, sleep

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_worker import (
    IVSpoolDrain,
    IVSpoolWorker,
)


def wait_until(predicate, timeout=3.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(0.01)
    return predicate()


def test_worker_start_stop(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "lifecycle.db"))
    drain = IVSpoolDrain(spool, lambda batch: None)
    worker = IVSpoolWorker(drain, idle_seconds=0.01)

    worker.start()
    assert worker.thread is not None
    assert worker.thread.is_alive()

    assert worker.stop(timeout=3.0)
    assert not worker.thread.is_alive()


def test_repeated_start_keeps_single_thread(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "single.db"))
    drain = IVSpoolDrain(spool, lambda batch: None)
    worker = IVSpoolWorker(drain, idle_seconds=0.01)

    try:
        worker.start()
        original = worker.thread

        worker.start()

        assert worker.thread is original
        assert original.is_alive()
    finally:
        assert worker.stop(timeout=3.0)


def test_restart_drains_pending_spool(tmp_path):
    path = str(tmp_path / "restart.db")
    spool = DurableIVSpool(path)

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

    committed = []
    drain = IVSpoolDrain(
        spool,
        lambda batch: committed.extend(batch),
    )
    worker = IVSpoolWorker(drain, idle_seconds=0.01)

    worker.start()
    try:
        assert wait_until(lambda: spool.pending_count() == 0)
        assert len(committed) == 1
        assert committed[0]["payload"]["iv"] == 15.5
    finally:
        assert worker.stop(timeout=3.0)

    worker.start()
    try:
        assert wait_until(
            lambda: worker.thread is not None
            and worker.thread.is_alive()
        )
        assert spool.pending_count() == 0
        assert len(committed) == 1
    finally:
        assert worker.stop(timeout=3.0)


def test_stop_waits_for_inflight_commit(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "inflight.db"))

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

    entered = Event()
    release = Event()

    def slow_commit(batch):
        entered.set()
        assert release.wait(timeout=3.0)

    drain = IVSpoolDrain(spool, slow_commit)
    worker = IVSpoolWorker(drain, idle_seconds=0.01)

    worker.start()

    try:
        assert entered.wait(timeout=3.0)

        # A short stop timeout must not falsely report success.
        assert worker.stop(timeout=0.01) is False
        assert spool.pending_count() == 1

        release.set()

        assert worker.stop(timeout=3.0) is True
        assert spool.pending_count() == 0
    finally:
        release.set()
        worker.stop(timeout=3.0)
