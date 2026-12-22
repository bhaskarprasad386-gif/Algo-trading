"""Commit-before-ACK and restart recovery regression tests."""
import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_worker import IVSpoolDrain


def test_failed_destination_commit_never_acks(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.sqlite")
    spool.append("CE:100", {"iv": 12.0})
    def failing(_batch):
        raise RuntimeError("database locked")
    drain = IVSpoolDrain(spool, failing)
    with pytest.raises(RuntimeError, match="database locked"):
        drain.drain_once()
    assert DurableIVSpool(tmp_path / "spool.sqlite").pending_count() == 1


def test_recovery_replays_in_fifo_and_acks(tmp_path):
    path = tmp_path / "spool.sqlite"
    spool = DurableIVSpool(path)
    spool.append("CE:100", {"iv": 12.0})
    spool.append("PE:101", {"iv": 13.0})
    persisted = {}
    def commit(batch):
        for row in batch:
            persisted.setdefault(row["identity"], row["payload"])
    worker = IVSpoolDrain(DurableIVSpool(path), commit, batch_size=1)
    assert worker.drain_once().acknowledged == 1
    assert worker.drain_once().acknowledged == 1
    assert worker.drain_once().attempted == 0
    assert list(persisted) == ["CE:100", "PE:101"]
    assert DurableIVSpool(path).pending_count() == 0


def test_commit_success_ack_failure_remains_replay_safe(tmp_path, monkeypatch):
    spool = DurableIVSpool(tmp_path / "spool.sqlite")
    spool.append("CE:100", {"iv": 12.0})
    destination = {}
    def commit(batch):
        for row in batch:
            destination.setdefault(row["identity"], row["payload"])
    drain = IVSpoolDrain(spool, commit)
    original_ack = spool.acknowledge
    def fail_ack(_ids):
        raise RuntimeError("ack unavailable")
    monkeypatch.setattr(spool, "acknowledge", fail_ack)
    with pytest.raises(RuntimeError, match="ack unavailable"):
        drain.drain_once()
    assert spool.pending_count() == 1
    monkeypatch.setattr(spool, "acknowledge", original_ack)
    assert drain.drain_once().acknowledged == 1
    assert len(destination) == 1


def test_concurrent_drain_rejected_without_double_commit(tmp_path):
    from threading import Event, Thread

    spool = DurableIVSpool(tmp_path / "spool.sqlite")
    spool.append("CE:100", {"iv": 12.0})
    entered, release = Event(), Event()
    committed = []

    def slow_commit(batch):
        entered.set()
        assert release.wait(3), "destination commit timed out"
        committed.extend(batch)

    drain = IVSpoolDrain(spool, slow_commit)
    failures = []

    def first_call():
        try:
            drain.drain_once()
        except Exception as exc:
            failures.append(exc)

    thread = Thread(target=first_call)
    thread.start()
    try:
        assert entered.wait(3), "first drain never entered destination"
        with pytest.raises(RuntimeError, match="IV_SPOOL_DRAIN_ALREADY_RUNNING"):
            drain.drain_once()
        assert spool.pending_count() == 1
    finally:
        release.set()
        thread.join(3)
    assert not thread.is_alive()
    assert not failures
    assert len(committed) == 1
    assert spool.pending_count() == 0


def test_distinct_drain_instances_cannot_overlap_on_same_spool(tmp_path):
    from threading import Event, Thread

    path = tmp_path / "shared.sqlite"
    first_spool = DurableIVSpool(path)
    first_spool.append("CE:100", {"iv": 12.0})
    entered, release = Event(), Event()
    commits = []

    def blocking_commit(batch):
        entered.set()
        assert release.wait(3)
        commits.extend(batch)

    first = IVSpoolDrain(first_spool, blocking_commit)
    second = IVSpoolDrain(DurableIVSpool(path), lambda batch: commits.extend(batch))
    errors = []

    def run_first():
        try:
            first.drain_once()
        except Exception as exc:
            errors.append(exc)

    thread = Thread(target=run_first)
    thread.start()
    try:
        assert entered.wait(3)
        with pytest.raises(RuntimeError, match="IV_SPOOL_DRAIN_OWNER_BUSY"):
            second.drain_once()
        assert first_spool.pending_count() == 1
    finally:
        release.set()
        thread.join(3)
    assert not thread.is_alive()
    assert not errors
    assert len(commits) == 1
    assert second.drain_once().attempted == 0
