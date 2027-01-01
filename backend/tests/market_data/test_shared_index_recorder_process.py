"""Actual spawned-process ownership, ACK, crash and restart regressions."""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Thread
from time import monotonic, monotonic_ns, sleep, time_ns
from types import SimpleNamespace
import multiprocessing
import os
import sqlite3

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_recorder_process import (
    SharedIndexRecorderProcess, _IPCCollectionPressure, IPC_PRESSURED_COLLECTION_SECONDS, _receive, _send,
)
from app.market_data.shared_index_runtime_factory import create_shared_index_observation_journal
from app.market_data.shared_index_spool_recorder import SpoolRecorderError


def _record(i, *, timestamp=None):
    return MarketDataRecord(
        InstrumentKey("NSE", "NSE", f"recorder-{i}"), f"INDEX-{i}",
        InstrumentType.INDEX, time_ns() if timestamp is None else timestamp,
        ltp=100 + i, underlying="NIFTY", payload={"id": i},
    )


def _wait(predicate, timeout=8):
    end = monotonic() + timeout
    while monotonic() < end:
        if predicate():
            return
        sleep(.02)
    assert predicate(), "condition did not become true before deadline"


def _new(tmp_path, **kwargs):
    return SharedIndexRecorderProcess(
        str(tmp_path / "journal.sqlite3"), spool_path=str(tmp_path / "journal.spool"),
        spool_checkpoint_interval_seconds=.25, **kwargs,
    )


def _count_events(tmp_path):
    count = 0
    for path in tmp_path.glob("journal_????_??_??.sqlite3"):
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
            # A new shard file is visible before its initial schema transaction
            # commits. Treat only that transient observation as not yet ready.
            # Missing tables never count as committed events; other SQL errors
            # propagate and the original exact-count deadline remains strict.
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='data_catalog'").fetchone() is None:
                continue
            count += db.execute("SELECT COUNT(*) FROM data_catalog WHERE source='shared-index-runner'").fetchone()[0]
    return count


def test_spawned_owner_survives_spawning_thread_and_replays_exactly_after_kill(tmp_path):
    proxy = _new(tmp_path, checkpoint_delay_ms=20)
    startup_errors = []

    def start():
        try:
            proxy.start()
        except BaseException as exc:
            startup_errors.append(exc)

    starter = Thread(target=start)
    starter.start()
    starter.join(10)
    assert not starter.is_alive() and not startup_errors
    try:
        first = proxy.recorder_snapshot()
        assert first["process_isolated"] and first["process_pid"] != os.getpid()
        assert first["running"] and first["process_generation"] == 1
        # The serial IPC child owns the fsync group for monolithic as well
        # as segmented spools; no redundant worker queue or Event rendezvous.
        assert first["append_execution"] == "EXCLUSIVE_IPC_OWNER"
        assert first["append_worker_alive"] is False
        with pytest.raises(RuntimeError, match="active process owner"):
            SharedIndexDurableSpool(tmp_path / "journal.spool")
        # Delayed source data isn't rejected because of age.
        old_time = time_ns() - 15 * 60 * 1_000_000_000
        with ThreadPoolExecutor(max_workers=20) as pool:
            results = list(pool.map(lambda i: proxy.admit_with_sequence(_record(i, timestamp=old_time+i)), range(80)))
        assert results == [(True, None)] * 80
        assert proxy.recorder_snapshot()["ipc_acked"] == 80
        # Crash immediately after known ACKs; SQLite may not have caught up.
        old = proxy._process
        old_pid = old.pid
        old.kill()
        old.join(5)
        assert not old.is_alive()
        _wait(lambda: proxy.recorder_snapshot()["failed"])
        assert proxy.try_external_replay_manifest() is None
        with pytest.raises(SpoolRecorderError):
            proxy.admit(_record(1000))
        assert proxy.retry_spool_recorder()
        assert proxy.recorder_snapshot()["process_pid"] != old_pid
        assert proxy.recorder_snapshot()["process_generation"] == 2
        assert proxy.admit(_record(81))
        _wait(lambda: _count_events(tmp_path) == 81)
        _wait(lambda: (proxy.try_external_replay_manifest() or {}).get("committed_sequence", 0) >= 81)
        assert proxy.recorder_snapshot()["ipc_acked"] == 81
        assert not proxy.retry_spool_recorder()
    finally:
        proxy.close()
    assert _count_events(tmp_path) == 81
    with SharedIndexDurableSpool(tmp_path / "journal.spool"):
        pass  # sole spool lease released after child retirement


def _fake_child(pipe, _parent, _path, _options, delay):
    try:
        _send(pipe, ("ready", ({"recorder": {"running": True, "failed": False}}, {"committed_sequence": 0})))
        while True:
            kind, data = _receive(pipe)
            if kind == "append":
                sleep(delay / 100)
                _send(pipe, ("ack", (len(data), None)))
            elif kind == "status":
                _send(pipe, ("status", ({"recorder": {"running": True, "failed": False}}, {"committed_sequence": 0})))
            elif kind == "close":
                _send(pipe, ("closed", None))
                return
    except (EOFError, BrokenPipeError):
        pass
    finally:
        pipe.close()


def test_timeout_fences_late_ack_and_bounded_queue(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=100,
                 ack_timeout_seconds=.6, ipc_capacity=1)
    proxy.start()
    errors = []
    outcome = []

    def admit():
        try:
            outcome.append(proxy.admit(_record(1)))
        except BaseException as exc:
            errors.append(exc)

    try:
        worker = Thread(target=admit)
        worker.start()
        _wait(lambda: proxy.recorder_snapshot()["ipc_in_flight"] == 1)
        with pytest.raises(SpoolRecorderError, match="queue full"):
            proxy.admit(_record(2))
        worker.join(3)
        assert not worker.is_alive() and not outcome
        assert len(errors) == 1 and "deadline" in str(errors[0])
        sleep(.6)  # fake child sends a late ACK; it must not become live.
        snapshot = proxy.recorder_snapshot()
        assert snapshot["failed"] and snapshot["ipc_acked"] == 0
        assert snapshot["ipc_uncertain"] == 1 and snapshot["ipc_rejected"] == 1
        assert snapshot["ipc_ack_timeouts"] == 1
        evidence = snapshot["last_fence_evidence"]
        assert evidence["ipc_phase"] == "APPEND_EXCHANGE"
        assert evidence["active_records"] == 1 and evidence["pending_records"] == 0
        assert evidence["oldest_active_age_ms"] >= 550
        assert evidence["oldest_pending_age_ms"] is None
        assert evidence["ack_timeout_seconds"] == .6
        assert proxy.try_external_replay_manifest() is None
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()
    assert proxy._process is None and proxy._io is None


def _malformed_ack_child(pipe, *_args):
    try:
        _send(pipe, ("ready", ({"recorder": {"running": True, "failed": False}}, None)))
        while True:
            kind, data = _receive(pipe)
            if kind == "append":
                _send(pipe, ("ack", (len(data) + 1, None)))
                return
            _send(pipe, ("status", ({"recorder": {"running": True, "failed": False}}, None)))
    finally:
        pipe.close()


def test_malformed_ack_fenced_without_live_acceptance(tmp_path):
    proxy = _new(tmp_path, _child_target=_malformed_ack_child)
    proxy.start()
    try:
        with pytest.raises(SpoolRecorderError, match="incomplete durable recorder ACK"):
            proxy.admit(_record(1))
        state = proxy.recorder_snapshot()
        assert state["failed"] and state["ipc_uncertain"] == 1 and state["ipc_acked"] == 0
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()


def test_close_drains_already_accepted_ipc_and_rejects_new_requests(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=15)
    proxy.start()
    result = []
    worker = Thread(target=lambda: result.append(proxy.admit(_record(1))))
    worker.start()
    _wait(lambda: proxy.recorder_snapshot()["ipc_in_flight"] == 1)
    closer = Thread(target=proxy.close)
    closer.start()
    _wait(lambda: proxy._closing)
    with pytest.raises(SpoolRecorderError):
        proxy.admit(_record(2))
    closer.join(5)
    worker.join(5)
    assert not closer.is_alive() and not worker.is_alive()
    assert result == [True] and proxy._process is None and proxy._io is None


def _unready_child(pipe, *_args):
    sleep(30)


def test_startup_timeout_cleans_up_unready_owner(tmp_path):
    proxy = _new(tmp_path, _child_target=_unready_child, startup_timeout_seconds=1)
    try:
        with pytest.raises(SpoolRecorderError, match="startup deadline"):
            proxy.start()
        assert proxy._process is None and proxy._io is None
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()


def _outer_owner(pipe, path):
    proxy = _new(Path(path))
    proxy.start()
    pipe.send(proxy.recorder_snapshot()["process_pid"])
    sleep(30)


def test_parent_sigkill_releases_child_spool_lease(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe(duplex=False)
    outer = ctx.Process(target=_outer_owner, args=(child, str(tmp_path)))
    outer.start()
    child.close()
    try:
        assert parent.poll(10)
        child_pid = parent.recv()
        assert child_pid != outer.pid
        outer.kill()
        outer.join(5)
        assert not outer.is_alive()

        def lease_released():
            try:
                with SharedIndexDurableSpool(tmp_path / "journal.spool"):
                    return True
            except RuntimeError as exc:
                assert "active process owner" in str(exc)
                return False
        _wait(lease_released, timeout=5)
    finally:
        if outer.is_alive():
            outer.kill()
        outer.join(5)
        outer.close()
        parent.close()


def test_batch_validation_before_spool_and_capacity(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "batch.sqlite3"), spool_path=str(tmp_path / "batch.spool"),
        spool_append_queue_capacity=2,
    )
    journal.start()
    try:
        with pytest.raises(ValueError, match="timestamp"):
            journal.admit_spool_batch((_record(1), _record(2, timestamp=0)))
        assert journal.recorder_snapshot()["spool_appended"] == 0
        with pytest.raises(SpoolRecorderError, match="queue is full"):
            journal.admit_spool_batch(tuple(_record(i) for i in range(3)))
        assert journal.recorder_snapshot()["spool_appended"] == 0
        journal.admit_spool_batch((_record(4), _record(5)))
        assert journal.recorder_snapshot()["spool_appended"] == 2
    finally:
        journal.close()


def test_runtime_factory_requires_explicit_dedicated_owner(tmp_path):
    config = SimpleNamespace(
        SHARED_INDEX_RECORDER_PROCESS_ENABLED=True,
        SHARED_INDEX_OBSERVATION_JOURNAL_DB=str(tmp_path / "factory.sqlite3"),
        SHARED_INDEX_OBSERVATION_QUEUE_MAX=10000, SHARED_INDEX_OBSERVATION_BATCH_SIZE=250,
        SHARED_INDEX_OBSERVATION_FLUSH_SECONDS=.25, SHARED_INDEX_OBSERVATION_PUT_TIMEOUT_SECONDS=2.,
    )
    with pytest.raises(ValueError, match="dedicated owner"):
        create_shared_index_observation_journal(config, external_replay_enabled=True)
    with pytest.raises(ValueError, match="external replay"):
        create_shared_index_observation_journal(config, dedicated_owner=True)
    config.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED = True
    config.SHARED_INDEX_RECORDER_PROCESS_ENABLED = False
    with pytest.raises(ValueError, match="requires isolated recorder"):
        create_shared_index_observation_journal(config, dedicated_owner=True, external_replay_enabled=True)
    config.SHARED_INDEX_RECORDER_PROCESS_ENABLED = True
    config.SHARED_INDEX_SEGMENTED_SPOOL_ENABLED = True
    with pytest.raises(ValueError, match="requires microbatch admission"):
        create_shared_index_observation_journal(config, dedicated_owner=True, external_replay_enabled=True)
    config.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED = True
    journal = create_shared_index_observation_journal(config, dedicated_owner=True, external_replay_enabled=True)
    assert isinstance(journal, SharedIndexRecorderProcess)
    assert not (tmp_path / "factory.sqlite3.spool").exists()
    journal.close()


def _crash_after_fsync_child(pipe, parent_pid, path, options, _delay):
    from app.market_data.shared_index_recorder_process import _bind_parent_lifetime

    _bind_parent_lifetime(parent_pid)
    journal = SharedIndexObservationJournal(path, **options)
    journal.start()
    _send(pipe, ("ready", (journal.snapshot(), journal.try_external_replay_manifest())))
    while True:
        kind, data = _receive(pipe)
        if kind == "append":
            journal.admit_spool_batch(data)
            os._exit(77)  # real fsynced spool, but intentionally no IPC ACK
        _send(pipe, ("status", (journal.snapshot(), journal.try_external_replay_manifest())))


@pytest.mark.parametrize("nonblocking", [False, True])
def test_real_crash_after_fsync_before_ipc_ack_replays_without_false_live_ack(tmp_path, nonblocking):
    from app.market_data.shared_index_recorder_process import _recorder_child

    proxy = _new(tmp_path, _child_target=_crash_after_fsync_child)
    proxy.start()
    try:
        with pytest.raises(SpoolRecorderError):
            if nonblocking:
                proxy.submit_admission(_record(1)).result(10)
            else:
                proxy.admit(_record(1))
        state = proxy.recorder_snapshot()
        assert state["failed"] and state["ipc_uncertain"] == 1 and state["ipc_acked"] == 0
        proxy._child_target = _recorder_child
        assert proxy.retry_spool_recorder()
        _wait(lambda: _count_events(tmp_path) == 1)
        assert proxy.recorder_snapshot()["ipc_acked"] == 0
        assert proxy.admit(_record(2))
        _wait(lambda: _count_events(tmp_path) == 2)
    finally:
        proxy.close()
    assert _count_events(tmp_path) == 2


def test_nonblocking_submission_deadline_without_waiter_or_health_poll(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=100,
                 ack_timeout_seconds=.5, ipc_capacity=3)
    proxy.start()
    try:
        tickets = [proxy.submit_admission(_record(i)) for i in range(3)]
        assert not any(ticket.done() for ticket in tickets)
        # No result(), health or manifest call is needed to trigger the fence.
        _wait(lambda: all(ticket.done() for ticket in tickets), timeout=2)
        for ticket in tickets:
            with pytest.raises(SpoolRecorderError, match="deadline"):
                ticket.result(0)
        sleep(.75)
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_acked"] == 0 and snapshot["ipc_ack_timeouts"] == 1
        assert snapshot["ipc_uncertain"] + snapshot["ipc_cancelled_before_send"] == 3
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()
    assert proxy._watchdog is None


def test_nonblocking_real_batch_is_durable_and_replays_exactly(tmp_path):
    proxy = _new(tmp_path)
    proxy.start()
    try:
        tickets = [proxy.submit_admission(_record(i)) for i in range(52)]
        assert [ticket.result(10) for ticket in tickets] == [(True, None)] * 52
        _wait(lambda: _count_events(tmp_path) == 52)
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_acked"] == 52 and snapshot["ipc_max_batch"] > 1
    finally:
        proxy.close()
    assert _count_events(tmp_path) == 52 and proxy._watchdog is None


def test_atomic_group_capacity_and_timeout_counts_records_not_requests(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=100,
                 ack_timeout_seconds=.6, ipc_capacity=5)
    proxy.start()
    try:
        first = proxy.submit_batch_admission(tuple(_record(i) for i in range(3)))
        _wait(lambda: proxy.recorder_snapshot()["ipc_in_flight"] == 3)
        second = proxy.submit_batch_admission(tuple(_record(i) for i in range(3, 5)))
        with pytest.raises(SpoolRecorderError, match="queue full"):
            proxy.submit_batch_admission(tuple(_record(i) for i in range(5, 7)))
        _wait(lambda: first.done() and second.done(), timeout=2)
        for receipt in (first, second):
            with pytest.raises(SpoolRecorderError, match="deadline"):
                receipt.result(0)
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_admitted"] == 5 and snapshot["ipc_rejected"] == 2
        assert snapshot["ipc_uncertain"] == 3 and snapshot["ipc_cancelled_before_send"] == 2
        assert snapshot["ipc_acked"] == 0 and snapshot["ipc_ack_timeouts"] == 1
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()


def test_real_recorder_respects_group_boundary_when_combined_frame_would_exceed_limit(tmp_path):
    proxy = _new(tmp_path)
    proxy.start()
    try:
        first = proxy.submit_batch_admission(tuple(_record(i) for i in range(50)))
        second = proxy.submit_batch_admission(tuple(_record(i) for i in range(50, 70)))
        assert first.result(10) == second.result(10) == (True, None)
        _wait(lambda: _count_events(tmp_path) == 70)
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_admitted"] == snapshot["ipc_acked"] == 70
        assert snapshot["ipc_max_batch"] == snapshot["ipc_max_submission_group"] == 50
        assert snapshot["ipc_batches"] == 2 and snapshot["ipc_submission_groups"] == 2
    finally:
        proxy.close()


@pytest.mark.parametrize("segmented", [False, True])
def test_group_fsync_before_child_crash_replays_without_partial_live_ack(tmp_path, segmented):
    from app.market_data.shared_index_recorder_process import _recorder_child
    proxy = _new(tmp_path, _child_target=_crash_after_fsync_child, spool_segmented=segmented)
    proxy.start()
    try:
        ticket = proxy.submit_batch_admission(tuple(_record(i) for i in range(8)))
        with pytest.raises(SpoolRecorderError):
            ticket.result(10)
        assert proxy.recorder_snapshot()["ipc_uncertain"] == 8
        assert proxy.recorder_snapshot()["ipc_acked"] == 0
        proxy._child_target = _recorder_child
        assert proxy.retry_spool_recorder()
        _wait(lambda: _count_events(tmp_path) == 8)
        assert proxy.recorder_snapshot()["ipc_acked"] == 0
    finally:
        proxy.close()

def test_real_segmented_recorder_rollover_reclaim_and_restart_exact_counts(tmp_path):
    proxy = _new(tmp_path, spool_segmented=True, spool_segment_bytes=1024)
    proxy.start()
    try:
        for group in range(10):
            proxy.submit_batch_admission(tuple(_record(group * 8 + i) for i in range(8))).result(5)
        _wait(lambda: proxy.recorder_snapshot().get("spool_segment_reclaims", 0) > 0)
        _wait(lambda: _count_events(tmp_path) == 80)
        state = proxy.recorder_snapshot()
        assert state["ipc_acked"] == 80
        assert state["ipc_queue_wait_count"] == 80
        assert state["ipc_send_count"] == state["ipc_receive_count"] == state["ipc_batches"]
        assert state["ipc_receipt_resolution_count"] == state["ipc_batches"]
        assert state["status_sample_count"] > 0
        assert state["spool"]["start_offset"] > 0
        assert state["spool"]["fsync_count"] > 0
        assert state["append_execution"] == "EXCLUSIVE_IPC_OWNER" and not state["append_worker_alive"]
        assert state["spool_compactions"] == 0
        assert state["spool"]["replay_isolation"] == "PINNED_IMMUTABLE_SEGMENTS"
        old = proxy._process
        old.kill()
        old.join(5)
        _wait(lambda: proxy.recorder_snapshot()["failed"])
        assert proxy.retry_spool_recorder()
        proxy.submit_batch_admission(tuple(_record(80+i) for i in range(8))).result(5)
        _wait(lambda: _count_events(tmp_path) == 88)
        _wait(lambda: (proxy.try_external_replay_manifest() or {}).get("committed_sequence", 0) >= 88)
        assert proxy.recorder_snapshot()["ipc_acked"] == 88
    finally:
        proxy.close()
    assert _count_events(tmp_path) == 88

def test_active_request_deadline_not_prematurely_fenced_by_older_heartbeat(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=15, ack_timeout_seconds=2)
    proxy.start()
    try:
        receipt = proxy.submit_admission(_record(1))
        _wait(lambda: proxy.recorder_snapshot()["ipc_in_flight"] == 1)
        with proxy._condition:
            old_reply = proxy._last_reply
            proxy._last_reply = monotonic() - 3
            try:
                proxy._check_locked(check_process=False)
                assert proxy._failed is None
                assert proxy._metrics["ipc_ack_timeouts"] == 0
            finally:
                proxy._last_reply = old_reply
        receipt.result(3)
        assert proxy.recorder_snapshot()["ipc_acked"] == 1
    finally:
        proxy.close()


@pytest.mark.parametrize("method", ["recorder_snapshot", "snapshot", "try_external_replay_manifest"])
def test_status_copy_never_holds_ack_lock_or_revives_fenced_manifest(tmp_path, monkeypatch, method):
    import app.market_data.shared_index_recorder_process as module

    proxy = _new(tmp_path, _child_target=_fake_child, ack_timeout_seconds=2.)
    proxy.start()
    entered, release = Event(), Event()
    results = []
    copy = module.deepcopy
    thread = Thread(target=lambda: results.append(getattr(proxy, method)()))

    def blocked(value):
        from threading import current_thread
        if current_thread() is thread:
            entered.set()
            assert release.wait(5)
        return copy(value)

    monkeypatch.setattr(module, "deepcopy", blocked)
    try:
        thread.start()
        assert entered.wait(3)
        # Snapshot copy is still blocked, but the actual IPC thread can resolve.
        ticket = proxy.submit_admission(_record(1))
        assert ticket.result(timeout=1) == (True, None)
        metrics = proxy.recorder_snapshot()
        for phase in ("send", "receive", "receipt_resolution"):
            assert metrics[f"ipc_{phase}_count"] == 1
            assert metrics[f"ipc_{phase}_cpu_total_ns"] > 0
            assert metrics[f"ipc_{phase}_cpu_max_ns"] > 0
        if method == "try_external_replay_manifest":
            with proxy._receipt_guard():
                proxy._fence_locked("test fence during copy")
        release.set()
        thread.join(3)
        assert not thread.is_alive() and len(results) == 1
        if method == "try_external_replay_manifest":
            assert results == [None]
        else:
            results[0]["recorder" if method == "snapshot" else "running"] = False
            assert proxy.recorder_snapshot()["running"]
    finally:
        release.set()
        thread.join(5)
        if proxy.recorder_snapshot()["failed"]:
            with pytest.raises(SpoolRecorderError):
                proxy.close()
        else:
            proxy.close()


def test_shard_event_probe_handles_initial_schema_visibility_without_false_count(tmp_path):
    shard = tmp_path / "journal_2026_12_08.sqlite3"
    with sqlite3.connect(shard) as writer:
        writer.execute("BEGIN")
        writer.execute("CREATE TABLE data_catalog (source TEXT)")
        assert _count_events(tmp_path) == 0
        writer.execute("INSERT INTO data_catalog VALUES ('shared-index-runner')")
        writer.commit()
        assert _count_events(tmp_path) == 1


def test_ack_scheduler_wakeup_does_not_hold_recorder_admission_lock(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=5, ack_timeout_seconds=3)
    proxy.start()
    entered, release, submitted = Event(), Event(), Event()
    outcomes = []

    def wake():
        entered.set()
        assert release.wait(3)

    def submit():
        outcomes.append(proxy.submit_admission(_record(2)))
        submitted.set()

    worker = Thread(target=submit)
    try:
        first = proxy.submit_admission(_record(1))
        first._notify_when_done(wake)
        assert entered.wait(2)
        assert first.result(0) == (True, None)
        worker.start()
        assert submitted.wait(1), "producer blocked behind completed receipt notification"
        assert proxy.recorder_snapshot()["ipc_acked"] == 1
        assert not outcomes[0].done()
        release.set()
        outcomes[0].result(2)
        _wait(lambda: proxy.recorder_snapshot()["ipc_receipt_notification_count"] == 1)
        assert proxy.recorder_snapshot()["ipc_acked"] == 2
    finally:
        release.set()
        if worker.ident is not None:
            worker.join(3)
        proxy.close()


def _malformed_status_after_ack_child(pipe, *_args):
    try:
        _send(pipe, ("ready", ({"recorder": {"running": True, "failed": False}}, None)))
        kind, data = _receive(pipe)
        assert kind == "append"
        sleep(.05)
        _send(pipe, ("ack", (len(data), ({}, None))))
    finally:
        pipe.close()


def test_valid_ack_wakeup_not_lost_when_status_sample_fences_recorder(tmp_path):
    proxy = _new(tmp_path, _child_target=_malformed_status_after_ack_child)
    proxy.start()
    ready = Event()
    try:
        ticket = proxy.submit_admission(_record(1))
        ticket._notify_when_done(ready.set)
        assert ticket.result(2) == (True, None)
        assert ready.wait(2)
        _wait(lambda: proxy.recorder_snapshot()["failed"])
        assert proxy.recorder_snapshot()["ipc_acked"] == 1
        assert proxy.recorder_snapshot()["ipc_uncertain"] == 0
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()


@pytest.mark.parametrize("capacity, expected", [(1, 1), (5, 5), (16, 16), (4096, 16)])
def test_ipc_ready_group_target_is_bounded_by_capacity(tmp_path, capacity, expected):
    proxy = _new(tmp_path, ipc_capacity=capacity)
    try:
        assert proxy._ready_group_target == expected
    finally:
        proxy.close()


def _child_with_forbidden_consumer_checkpoint_query(pipe, parent, path, options, delay):
    from app.market_data.shared_index_recorder_process import _recorder_child
    def forbidden(_self):
        raise AssertionError("consumer checkpoint SQL entered recorder IPC status")
    SharedIndexObservationJournal.consumer_checkpoints_snapshot = forbidden
    _recorder_child(pipe, parent, path, options, delay)


def test_real_recorder_status_and_ack_do_not_query_consumer_checkpoint_db(tmp_path):
    proxy = _new(tmp_path, _child_target=_child_with_forbidden_consumer_checkpoint_query)
    proxy.start()
    try:
        assert proxy.snapshot()["consumer_checkpoints"]["status"] == "NOT_SAMPLED_ON_RECORDER_IPC"
        assert proxy.admit(_record(1))
        _wait(lambda: (proxy.try_external_replay_manifest() or {}).get("committed_sequence", 0) >= 1)
        assert proxy.admit(_record(2))
        _wait(lambda: _count_events(tmp_path) == 2)
        assert proxy.recorder_snapshot()["ipc_acked"] == 2
        assert proxy.recorder_snapshot()["status_sample_count"] >= 2
        assert proxy.recorder_snapshot()["last_fence_evidence"] is None
    finally:
        proxy.close()


@pytest.mark.parametrize("has_active", [False, True])
def test_deadline_watchdog_waits_for_absolute_deadline(tmp_path, monkeypatch, has_active):
    import app.market_data.shared_index_recorder_process as module

    proxy = _new(tmp_path, ack_timeout_seconds=10.)
    monkeypatch.setattr(module, "monotonic", lambda: 100.)
    proxy._ready.set()
    proxy._process = object()
    proxy._last_reply = 80. if has_active else 99.
    if has_active:
        proxy._active = [{"deadline": 104.}]
    waits = []
    monkeypatch.setattr(proxy._watchdog_stop, "wait", lambda delay: waits.append(delay) or True)
    proxy._watch_deadlines()
    assert waits == ([4.] if has_active else [9.])
    assert proxy._failed is None


def test_deadline_watchdog_idle_admission_cannot_advance_sleeping_deadline(tmp_path, monkeypatch):
    import app.market_data.shared_index_recorder_process as module

    proxy = _new(tmp_path, ack_timeout_seconds=10.)
    clock = [100.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    proxy._ready.set()
    proxy._process = object()
    proxy._last_reply = 99.
    waits = []

    def wait(delay):
        waits.append(delay)
        if len(waits) == 1:
            # Admission occurs while the watchdog sleeps without notifying it.
            proxy.submit_admission(_record(1))
            clock[0] += delay
            return False
        return True

    monkeypatch.setattr(proxy._watchdog_stop, "wait", wait)
    proxy._watch_deadlines()
    assert waits == [9., 1.]
    assert proxy._failed is None
    assert proxy._pending[0]["deadline"] == 110.


def _gated_post_ack_status_child(pipe, _parent, path, _options, _delay):
    release = Path(path + ".release-status")
    valid = ({"recorder": {"running": True, "failed": False}}, None)
    try:
        _send(pipe, ("ready", valid))
        while True:
            kind, data = _receive(pipe)
            if kind == "append":
                _send(pipe, ("ack_status_pending", (len(data), None)))
                end = monotonic() + 5
                while not release.exists() and monotonic() < end:
                    sleep(.01)
                if not release.exists():
                    raise RuntimeError("test status release timed out")
                _send(pipe, ("status", valid if release.read_text() == "valid" else ({}, None)))
            elif kind == "status":
                _send(pipe, ("status", valid))
            elif kind == "close":
                _send(pipe, ("closed", None))
                return
    finally:
        pipe.close()


@pytest.mark.parametrize("valid_status", [True, False])
def test_post_ack_status_cannot_block_confirmed_receipt_or_bypass_fence(tmp_path, valid_status):
    proxy = _new(tmp_path, _child_target=_gated_post_ack_status_child, ack_timeout_seconds=8.)
    proxy.start()
    release = tmp_path / "journal.sqlite3.release-status"
    ready = Event()
    try:
        first = proxy.submit_admission(_record(1))
        first._notify_when_done(ready.set)
        assert first.result(2) == (True, None)
        assert ready.wait(2)
        second = proxy.submit_admission(_record(2))
        assert not second.done()
        assert proxy.recorder_snapshot()["ipc_acked"] == 1
        temporary = release.with_suffix(".tmp")
        temporary.write_text("valid" if valid_status else "invalid")
        temporary.replace(release)
        if valid_status:
            assert second.result(3) == (True, None)
            state = proxy.recorder_snapshot()
            assert state["ipc_acked"] == 2
            assert state["ipc_post_ack_status_wait_count"] >= 1
            assert state["ipc_post_ack_status_wait_total_ns"] > 0
            assert state["ipc_post_ack_status_wait_cpu_total_ns"] >= 0
        else:
            with pytest.raises(SpoolRecorderError):
                second.result(3)
            state = proxy.recorder_snapshot()
            assert state["ipc_acked"] == 1
            assert state["ipc_cancelled_before_send"] == 1
            assert state["ipc_uncertain"] == 0
            assert state["ipc_post_ack_status_wait_count"] == 1
            assert state["ipc_post_ack_status_wait_total_ns"] > 0
    finally:
        if not release.exists():
            temporary = release.with_suffix(".tmp")
            temporary.write_text("valid")
            temporary.replace(release)
        if valid_status:
            proxy.close()
        else:
            with pytest.raises(SpoolRecorderError):
                proxy.close()


def test_ipc_single_pass_claim_preserves_whole_groups_fifo_and_record_weighted_wait(tmp_path, monkeypatch):
    import app.market_data.shared_index_recorder_process as module

    proxy = _new(tmp_path)
    groups = [tuple(_record(i) for i in range(50)),
              tuple(_record(i) for i in range(50, 64)),
              tuple(_record(i) for i in range(64, 66))]
    clock = [100]
    monkeypatch.setattr(module, "monotonic_ns", lambda: clock[0])
    try:
        with proxy._condition:
            requests = [{"records": group, "enqueued_ns": stamp}
                        for group, stamp in zip(groups, (70, 80, 90))]
            proxy._pending.extend(requests)
            proxy._pending_records = 66
            batch, frame = proxy._claim_ipc_batch_locked()
            assert batch == requests[:2]
            assert frame == groups[0] + groups[1]
            assert list(proxy._pending) == requests[2:]
            assert proxy._pending_records == 2 and proxy._active_records == 64
            assert proxy._metrics["ipc_queue_wait_count"] == 64
            assert proxy._metrics["ipc_queue_wait_total_ns"] == 50*30 + 14*20
            assert proxy._metrics["ipc_queue_wait_max_ns"] == 30
            # Emulate terminal ACK before claiming the next FIFO prefix.
            proxy._active = []
            proxy._active_records = 0
            clock[0] = 120
            batch, frame = proxy._claim_ipc_batch_locked()
            assert batch == requests[2:] and frame == groups[2]
            assert proxy._pending_records == 0 and proxy._active_records == 2
            assert proxy._metrics["ipc_queue_wait_count"] == 66
            assert proxy._metrics["ipc_queue_wait_total_ns"] == 50*30 + 14*20 + 2*30
            proxy._active = []
            proxy._active_records = 0
    finally:
        proxy.close()


@pytest.mark.parametrize("age_ms,budget_ms,pending,closing,expected", [
    (0., 100., 1, False, None),
    (0., 100., 16, False, "ready"),
    (0., 100., 1, True, "closing"),
    (2.5, 100., 1, False, "window_elapsed"),
    (0.5, 1., 1, False, "deadline_headroom"),
    (4., 0., 1, False, "deadline_headroom"),
])
def test_ipc_collection_exit_preserves_fixed_ack_headroom(age_ms,budget_ms,pending,closing,expected):
    from app.market_data.shared_index_recorder_process import (
        _ipc_collection_deadline, _ipc_dispatch_deadline, _ipc_collection_exit,
        IPC_APPEND_COLLECTION_SECONDS,
    )
    now = 100.
    oldest = {"enqueued_ns": int((now-age_ms/1000)*1e9), "deadline": now+budget_ms/1000}
    assert _ipc_collection_exit(pending,16,closing,now,oldest) == expected
    deadline = _ipc_dispatch_deadline(oldest)
    assert deadline <= _ipc_collection_deadline(oldest)
    assert deadline <= oldest["deadline"] - IPC_APPEND_COLLECTION_SECONDS
    assert deadline <= oldest["enqueued_ns"]/1e9 + IPC_APPEND_COLLECTION_SECONDS
    if expected in ("window_elapsed","deadline_headroom"):
        assert deadline <= now


def test_ipc_scheduler_accounting_and_capacity_after_real_drain(tmp_path):
    proxy = _new(tmp_path)
    proxy.start()
    try:
        receipts = [proxy.submit_batch_admission(tuple(_record(i) for i in range(start,start+8)))
                    for start in (1,9,17,25)]
        assert all(ticket.result(5)==(True,None) for ticket in receipts)
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_acked"] == 32
        assert snapshot["ipc_available_capacity"] == snapshot["ipc_capacity"]
        assert snapshot["ipc_oldest_outstanding_age_ms"] is None
        assert snapshot["ipc_oldest_ack_budget_remaining_ms"] is None
        exits = sum(snapshot["ipc_collection_exit_"+reason] for reason in
                    ("ready","closing","deadline_headroom","window_elapsed"))
        assert exits == snapshot["ipc_batches"]
        assert snapshot["ipc_group_capacity_unused_records"] == 64*exits - 32
    finally:
        proxy.close()


def test_fault_settlement_precedes_slow_and_broken_scheduler_wakeups(tmp_path):
    """A real timeout must terminalize all tickets before any callback."""
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=100,
                 ack_timeout_seconds=.5, ipc_capacity=4)
    proxy.start()
    entered, release, peer_notified = Event(), Event(), Event()
    calls = []

    def blocked_then_fail():
        calls.append("first")
        entered.set()
        assert release.wait(4)
        raise RuntimeError("synthetic scheduler fault")

    try:
        first = proxy.submit_admission(_record(1))
        first._notify_when_done(blocked_then_fail)
        _wait(lambda: proxy.recorder_snapshot()["ipc_in_flight"] == 1)
        second = proxy.submit_admission(_record(2))
        second._notify_when_done(lambda: (calls.append("second"), peer_notified.set()))
        assert entered.wait(3)
        # Check from a separate thread so a regression cannot hang the test.
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(proxy.recorder_snapshot)
            try:
                state = future.result(timeout=1)
                assert state["failed"] and state["ipc_fault_notifications_in_flight"] == 1
                assert state["ipc_uncertain"] == 1 and state["ipc_cancelled_before_send"] == 1
                assert state["ipc_pending"] == state["ipc_in_flight"] == 0
                for ticket in (first, second):
                    assert ticket.done()
                    with pytest.raises(SpoolRecorderError, match="deadline"):
                        ticket.result(0)
                assert not peer_notified.is_set()
            finally:
                release.set()
        assert peer_notified.wait(3)
        _wait(lambda: proxy.recorder_snapshot()["ipc_fault_wakeup_batches"] == 1)
        assert calls == ["first", "second"]
        state = proxy.recorder_snapshot()
        assert state["ipc_fault_wakeup_callbacks"] == 2
        assert state["ipc_fault_wakeup_errors"] == 1
        assert state["ipc_fault_notifications_in_flight"] == 0
        assert state["ipc_ack_timeouts"] == 1 and state["ipc_acked"] == 0
        assert proxy.try_external_replay_manifest() is None
    finally:
        release.set()
        with pytest.raises(SpoolRecorderError):
            proxy.close()


def test_recovery_cannot_overlap_fault_notification_on_non_owner_thread(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=100,
                 ack_timeout_seconds=5., startup_timeout_seconds=1.5)
    proxy.start()
    entered, release = Event(), Event()
    first = proxy.submit_admission(_record(1))
    first._notify_when_done(lambda: (entered.set(), release.wait(8)))
    _wait(lambda: proxy.recorder_snapshot()["ipc_in_flight"] == 1)

    def external_fault():
        with proxy._receipt_guard():
            proxy._fence_locked("synthetic external health fence")

    thread = Thread(target=external_fault)
    thread.start()
    try:
        assert entered.wait(2)
        assert first.done()
        generation = proxy.recorder_snapshot()["process_generation"]
        with pytest.raises(TimeoutError, match="fault notifications have not retired"):
            proxy.retry_spool_recorder()
        state = proxy.recorder_snapshot()
        assert state["process_generation"] == generation
        assert state["ipc_recovery_attempts"] == state["ipc_recovery_failures"] == 1
        release.set()
        thread.join(2)
        assert not thread.is_alive()
        proxy._checkpoint_delay_ms = 0
        assert proxy.retry_spool_recorder()
        assert proxy.admit(_record(2))
        state = proxy.recorder_snapshot()
        assert state["process_generation"] == generation + 1
        assert state["ipc_recovery_attempts"] == 2
        assert state["ipc_recovery_successes"] == state["ipc_recovery_failures"] == 1
        assert state["ipc_fault_notifications_in_flight"] == 0
        assert state["ipc_worker_alive"] and state["ipc_deadline_watchdog_alive"]
    finally:
        release.set()
        thread.join(2)
        proxy.close()


def test_recorder_status_age_distinguishes_ack_and_validated_status(tmp_path, monkeypatch):
    import app.market_data.shared_index_recorder_process as module
    proxy = _new(tmp_path)
    clock = [100.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    try:
        assert proxy.recorder_snapshot()["status_age_seconds"] is None
        with proxy._condition:
            proxy._apply_status_locked(({"recorder": {"running": True, "failed": False}}, None))
            proxy._last_reply = 104.
        clock[0] = 105.
        state = proxy.recorder_snapshot()
        assert state["status_age_seconds"] == 5.
        assert state["ipc_last_reply_age_seconds"] == 1.
        assert state["ipc_worker_alive"] is False
        assert state["ipc_deadline_watchdog_alive"] is False
        with proxy._condition:
            with pytest.raises(RuntimeError, match="invalid durable recorder status"):
                proxy._apply_status_locked(({}, None))
        assert proxy.recorder_snapshot()["status_age_seconds"] == 5.
        with proxy._condition:
            proxy._apply_status_locked(({"recorder": {"running": True, "failed": False}}, None))
        assert proxy.recorder_snapshot()["status_age_seconds"] == 0.
    finally:
        # No child was spawned; avoid manufacturing a live deadline.
        proxy._last_reply = 0.
        proxy.close()


@pytest.mark.parametrize("capacity", [5, 16, 24, 4096])
def test_pressure_ready_target_bounded_for_async_and_sync_receipts(tmp_path, capacity):
    """A pressured continuation can fill a larger group, but synchronous
    callers still flush on completion-dependent lane readiness."""
    from app.market_data.shared_index_spool_recorder import _append_collector_needs_wake
    proxy = _new(tmp_path, ipc_capacity=capacity)
    try:
        base = min(16, capacity)
        pressured = min(32, capacity)
        with proxy._receipt_guard():
            proxy._pending.append({"synchronous": False, "records": (_record(1),)})
            proxy._pending_records = 1
            assert proxy._effective_ready_target_locked() == base
            proxy._collection_pressure.observe(5_000_000)
            assert proxy._effective_ready_target_locked() == pressured
            assert _append_collector_needs_wake(pressured - 1, pressured, pressured)
            proxy._pending.clear()
            proxy._pending_records = 0
            proxy._pending.append({"synchronous": True, "records": (_record(2),)})
            proxy._pending_records = 1
            assert proxy._effective_ready_target_locked() == min(36, capacity)
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


def test_pressure_collection_shortens_for_late_core_receipt(tmp_path):
    """A core arrival must shorten, never restart, an options collection window."""
    from dataclasses import replace
    from app.market_data.contracts import OptionType
    from app.market_data.shared_index_recorder_process import _ipc_dispatch_deadline
    proxy = _new(tmp_path)
    try:
        option = replace(_record(1), instrument_type=InstrumentType.OPTION,
                         strike=24000, option_type=OptionType.CALL)
        future = replace(_record(2), instrument_type=InstrumentType.FUTURE)
        older = {"records": (option,), "enqueued_ns": 10_000_000_000,
                 "deadline": 10.100, "synchronous": False}
        with proxy._receipt_guard():
            proxy._collection_pressure.observe(5_000_000)
            proxy._pending.append(older)
            proxy._pending_records = 1
            window = proxy._effective_collection_window_locked()
            assert window == .008
            original = _ipc_dispatch_deadline(older, window)
            proxy._pending.append({"records": (future,), "synchronous": False, "urgent_core": True})
            proxy._pending_records = 2
            window = proxy._effective_collection_window_locked()
            assert window == .002
            assert _ipc_dispatch_deadline(older, window) < original
            assert older["deadline"] == 10.100
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


def test_aged_core_wakes_existing_fifo_group_without_changing_durable_ack(tmp_path):
    from time import monotonic_ns
    from app.market_data.shared_index_admission_continuation import CORE_ADMISSION_ENQUEUED_NS
    from app.market_data.shared_index_recorder_process import IPC_URGENT_CORE_QUEUE_AGE_NS, _ipc_dispatch_deadline
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = _new(tmp_path)
    proxy.start()
    try:
        with proxy._condition:
            option = record("options", 0)
            future = record("futures", 0)
            first = proxy.submit_admission(option)
            original_deadline = proxy._pending[0]["deadline"]
            assert proxy._effective_collection_window_locked() == .002
            token = CORE_ADMISSION_ENQUEUED_NS.set(monotonic_ns() - IPC_URGENT_CORE_QUEUE_AGE_NS - 1)
            try:
                second = proxy.submit_admission(future)
            finally:
                CORE_ADMISSION_ENQUEUED_NS.reset(token)
            assert [request["records"][0] for request in proxy._pending] == [option, future]
            assert proxy._pending[0]["deadline"] == original_deadline
            # A mixed cohort retains the normal absolute 2ms cap rather
            # than issuing an immediate undersized fsync on every aged core.
            assert proxy._effective_collection_window_locked() == .002
            assert _ipc_dispatch_deadline(proxy._pending[0], .002) <= original_deadline
            assert not first.done() and not second.done()
        assert first.result(5)[0] is True and second.result(5)[0] is True
        _wait(lambda: proxy.recorder_snapshot()["sqlite_committed"] == 2)
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_acked"] == 2
        assert snapshot["ipc_urgent_core_groups"] == 1
        assert snapshot["ipc_urgent_core_flush_batches"] == 1
        assert snapshot["ipc_ack_timeouts"] == 0
        assert _count_events(tmp_path) == 2
    finally:
        proxy.close()


def test_delayed_synchronous_options_keep_normal_collection_window(tmp_path):
    from app.market_data.shared_index_admission_continuation import OPTIONS_BACKLOG
    from benchmarks.benchmark_shared_index_production_paced import record
    proxy = _new(tmp_path)
    proxy.start()
    try:
        with proxy._condition:
            proxy._collection_pressure.active = True
            token = OPTIONS_BACKLOG.set(True)
            try:
                first = proxy.submit_admission(record("options", 0))
                assert proxy._effective_collection_window_locked() == .008
                deadline = proxy._pending[0]["deadline"]
                second = proxy._submit_batch_admission((record("options", 1),), synchronous=True)
                assert proxy._effective_collection_window_locked() == .002
                assert proxy._pending[0]["deadline"] == deadline
                assert not first.done() and not second.done()
            finally:
                OPTIONS_BACKLOG.reset(token)
        assert first.result(5)[0] and second.result(5)[0]
        _wait(lambda: proxy.recorder_snapshot()["sqlite_committed"] == 2)
    finally:
        proxy.close()


def test_urgent_core_preserves_absolute_short_cohort_window(tmp_path):
    from benchmarks.benchmark_shared_index_production_paced import record
    from app.market_data.shared_index_recorder_process import _ipc_dispatch_deadline
    proxy = _new(tmp_path)
    try:
        older = {"records": (record("options", 0),), "synchronous": True,
                 "deadline": 10.100, "enqueued_ns": 10_000_000_000}
        core = {"records": (record("futures", 0),), "synchronous": True,
                "urgent_core": True}
        with proxy._receipt_guard():
            proxy._pending.extend((older, core))
            proxy._pending_records = 2
            assert proxy._effective_collection_window_locked() == .002
            proxy._collection_pressure.observe(9_000_000)
            assert proxy._effective_collection_window_locked() == .002
            assert _ipc_dispatch_deadline(older, .002) == pytest.approx(10.002)
            assert older["deadline"] == 10.100
            core["synchronous"] = False
            assert proxy._effective_collection_window_locked() == .002
            proxy._pending.popleft()
            proxy._pending_records = 1
            assert proxy._effective_collection_window_locked() == .002
            proxy._collection_pressure.active = False
            assert proxy._effective_collection_window_locked() == 0.
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


def test_embedded_live_only_recorder_recovers_every_acked_record_without_replay(tmp_path):
    config = SimpleNamespace(
        SHARED_INDEX_RECORDER_PROCESS_ENABLED=True,
        SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED=True,
        SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED=True,
        SHARED_INDEX_OWNER_LOCK=str(tmp_path / "feed-owner.lock"),
        SHARED_INDEX_OBSERVATION_JOURNAL_DB=str(tmp_path / "journal.sqlite3"),
        SHARED_INDEX_OBSERVATION_QUEUE_MAX=10000,
        SHARED_INDEX_OBSERVATION_BATCH_SIZE=250,
        SHARED_INDEX_OBSERVATION_FLUSH_SECONDS=.25,
        SHARED_INDEX_OBSERVATION_PUT_TIMEOUT_SECONDS=2.,
    )
    # Constructor mode is explicit; the production lifespan holds the lease.
    # Use the real factory and spawned process; do not change global lease
    # state in the suite (the lifecycle of the feed lock is tested separately).
    with pytest.raises(ValueError, match="dedicated owner"):
        create_shared_index_observation_journal(config)
    config.SHARED_INDEX_OWNER_LOCK = ""
    with pytest.raises(ValueError, match="exclusive feed owner lease"):
        create_shared_index_observation_journal(config, embedded_live_only=True)
    config.SHARED_INDEX_OWNER_LOCK = str(tmp_path / "feed-owner.lock")
    config.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED = False
    config.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED = False
    with pytest.raises(ValueError, match="nonblocking continuation admission"):
        create_shared_index_observation_journal(config, embedded_live_only=True)
    config.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED = True
    config.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED = True
    config.SHARED_INDEX_SEGMENTED_SPOOL_ENABLED = True
    with pytest.raises(ValueError, match="does not migrate"):
        create_shared_index_observation_journal(config, embedded_live_only=True)
    config.SHARED_INDEX_SEGMENTED_SPOOL_ENABLED = False
    proxy = create_shared_index_observation_journal(config, embedded_live_only=True)
    proxy.start()
    try:
        assert proxy.recorder_snapshot()["live_only"] is True
        assert proxy.recorder_snapshot()["process_pid"] != os.getpid()
        assert proxy.snapshot()["external_replay"]["enabled"] is False
        assert proxy.try_external_replay_manifest() is None
        records = tuple(_record(i) for i in range(64))
        proxy.submit_batch_admission(records).result(8)
        assert proxy.recorder_snapshot()["ipc_acked"] == 64
        _wait(lambda: _count_events(tmp_path) == 64)
        ledger = tmp_path / "journal_arrival_sequence.sqlite3"
        with sqlite3.connect(f"file:{ledger}?mode=ro", uri=True) as db:
            assert db.execute(
                "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
                ("shared-index-runner", "tick"),
            ).fetchone() == (4096,)
        old = proxy._process
        old.kill()
        old.join(5)
        _wait(lambda: proxy.recorder_snapshot()["failed"])
        assert proxy.retry_spool_recorder()
        _wait(lambda: _count_events(tmp_path) == 64)
        proxy.submit_batch_admission(tuple(_record(i) for i in range(64, 80))).result(8)
        _wait(lambda: _count_events(tmp_path) == 80)
        # The old reserved sequence tail must never be reused after child death.
        with sqlite3.connect(f"file:{ledger}?mode=ro", uri=True) as db:
            assert db.execute(
                "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
                ("shared-index-runner", "tick"),
            ).fetchone()[0] >= 8192
        # A larger reservation must not change the materialized FIFO or
        # permit reuse of a single previously reserved sequence after death.
        # Unused IDs and IDs burned by idempotent duplicate recovery are
        # gaps, not missing accepted observations. The checkpoint may or
        # may not have flushed by the instant of this synthetic child kill.
        persisted = []
        for path in tmp_path.glob("journal_????_??_??.sqlite3"):
            with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
                assert db.execute("PRAGMA page_size").fetchone() == (1024,)
                persisted.extend(db.execute(
                    "SELECT sequence, instrument FROM data_catalog WHERE source='shared-index-runner' ORDER BY sequence"
                ))
        persisted.sort()
        sequences = [sequence for sequence, _ in persisted]
        assert sequences[:64] == list(range(1, 65))
        assert sequences[64] > 4096
        assert sequences[64:] == list(range(sequences[64], sequences[64] + 16))
        assert [instrument for _, instrument in persisted] == [
            f"NSE:NSE:recorder-{i}" for i in range(80)
        ]
        assert proxy.try_external_replay_manifest() is None
    finally:
        proxy.close()
    assert _count_events(tmp_path) == 80


def test_pressured_sync_mixed_cohort_does_not_flush_at_healthy_target(tmp_path):
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = _new(tmp_path)
    try:
        with proxy._receipt_guard():
            proxy._collection_pressure.observe(8_000_000)
            # 12 distinct options and all four core keys: a mixed cohort
            # must not flush early solely because it reached the healthy 16.
            rows = [record("options", i) for i in range(12)]
            rows += [record(lane, i) for lane in ("spot", "futures") for i in range(2)]
            for row in rows:
                proxy._pending.append({"synchronous": True, "records": (row,)})
            proxy._pending_records = len(rows)
            assert proxy._effective_ready_target_locked() == 36
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


def test_pressured_continuation_core_flushes_without_wait_and_prioritizes_core_fifo(tmp_path):
    from time import monotonic_ns
    from app.market_data.shared_index_admission_continuation import AdmissionTicket
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = _new(tmp_path)
    try:
        with proxy._receipt_guard():
            proxy._collection_pressure.observe(8_000_000)
            now_ns = monotonic_ns()
            opt1 = record("options", 0)
            opt2 = record("options", 1)
            fut1 = record("futures", 0)
            spot1 = record("spot", 0)
            for row, is_core in ((opt1, False), (opt2, False), (fut1, True), (spot1, True)):
                proxy._pending.append({
                    "synchronous": False,
                    "is_core": is_core,
                    "delayed_option": False,
                    "urgent_core": False,
                    "enqueued_ns": now_ns,
                    "ticket": AdmissionTicket(),
                    "deadline": 1e12,
                    "records": (row,),
                })
            proxy._pending_records = 4
            assert proxy._effective_collection_window_locked() == 0.008
            proxy._pending[-1]["urgent_core"] = True
            assert proxy._effective_collection_window_locked() == 0.002
            proxy._pending[-1]["urgent_core"] = False
            batch, records = proxy._claim_ipc_batch_locked()
            assert [r.instrument.value for r in records] == [
                fut1.instrument.value,
                spot1.instrument.value,
                opt1.instrument.value,
                opt2.instrument.value,
            ]
            assert len(batch) == 4
            proxy._active.clear()
            proxy._active_records = 0
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


def test_core_priority_caps_promoted_core_records_so_options_retains_half_batch(tmp_path):
    from time import monotonic_ns
    from app.market_data.shared_index_admission_continuation import AdmissionTicket
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = _new(tmp_path)
    try:
        with proxy._receipt_guard():
            now_ns = monotonic_ns()
            opts = tuple(record("options", i) for i in range(40))
            fut_a = tuple(record("futures", i) for i in range(16))
            fut_b = tuple(record("futures", i + 16) for i in range(16))
            fut_c = tuple(record("futures", i + 32) for i in range(16))
            for grp, is_core in ((opts, False), (fut_a, True), (fut_b, True), (fut_c, True)):
                proxy._pending.append({
                    "synchronous": False,
                    "is_core": is_core,
                    "delayed_option": False,
                    "urgent_core": False,
                    "enqueued_ns": now_ns,
                    "ticket": AdmissionTicket(),
                    "deadline": 1e12,
                    "records": grp,
                })
            proxy._pending_records = 88
            batch, records = proxy._claim_ipc_batch_locked()
            # Core promotion stops at 32 (fut_a + fut_b), leaving fut_c and opts waiting.
            assert len(records) == 32
            assert len(batch) == 2
            proxy._active.clear()
            proxy._active_records = 0
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


@pytest.mark.parametrize("sizes,age,selected", [
    ((8, 24, 16, 8, 8), 0, (1, 0, 3)),
    ((40, 16, 16, 8, 8), 149, (1, 2)),
    ((40, 16, 16, 8, 8), 150, (1, 0, 3)),
    ((64, 16, 16, 8, 8), 150, (0,)),
])
def test_promoted_fifo_and_oldest_receipt(tmp_path, monkeypatch, sizes, age, selected):
    import app.market_data.shared_index_recorder_process as module
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = _new(tmp_path)
    try:
        with proxy._receipt_guard():
            try:
                now = module.monotonic_ns()
                monkeypatch.setattr(module, "monotonic_ns", lambda: now)
                groups = []
                for i, size in enumerate(sizes):
                    lane = "options" if i in (0, 3) else "futures"
                    groups.append({"records": (record(lane, i),) * size,
                                   "enqueued_ns": now - age * 1_000_000 + i})
                proxy._pending.extend(groups)
                proxy._pending_records = sum(sizes)
                batch, frame = proxy._claim_ipc_batch_locked()
                assert batch == [groups[i] for i in selected]
                assert list(proxy._pending) == [g for i, g in enumerate(groups) if i not in selected]
                assert proxy._oldest_outstanding_locked() is groups[0]
                assert len(frame) == proxy._active_records == sum(sizes[i] for i in selected)
                assert proxy._pending_records == sum(sizes) - len(frame)
            finally:
                proxy._active.clear()
                proxy._exchange_head = None
                proxy._pending.clear()
                proxy._active_records = proxy._pending_records = 0
    finally:
        proxy.close()


def test_microbatch_ipc_window_is_scoped_and_urgent_core_still_flushes(tmp_path):
    from time import monotonic_ns
    from app.market_data.shared_index_event_transport import _invoke_admission_handler
    from app.market_data.shared_index_admission_continuation import MICROBATCH_DISPATCH
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = _new(tmp_path)
    option = record("options", 0)
    future = record("futures", 0)
    proxy.start()
    try:
        tickets = []
        with proxy._condition:
            def submit(group):
                assert MICROBATCH_DISPATCH.get()
                tickets.append(proxy.submit_batch_admission(group))

            _invoke_admission_handler(submit, (option,), lane="options", enqueued_ns=monotonic_ns())
            assert not MICROBATCH_DISPATCH.get()
            assert proxy._effective_collection_window_locked() == .008
            assert proxy._effective_ready_target_locked() == 32
            deadline = proxy._pending[0]["deadline"]
            tickets.append(proxy.submit_admission(future))
            assert proxy._effective_collection_window_locked() == .002
            _invoke_admission_handler(submit, (record("futures", 1),), lane="futures",
                                      enqueued_ns=monotonic_ns() - 20_000_000)
            assert proxy._effective_collection_window_locked() == .002
            assert proxy._pending[0]["deadline"] == deadline
        for ticket in tickets:
            assert ticket.result(5) == (True, None)
    finally:
        proxy.close()


def test_aged_microbatch_does_not_wait_for_another_collection_window():
    """A delayed batch must not accumulate another optional fsync wait."""
    proxy = SharedIndexRecorderProcess.__new__(SharedIndexRecorderProcess)
    proxy._collection_pressure = _IPCCollectionPressure()
    proxy._pending = deque([{
        "microbatch": True,
        "enqueued_ns": monotonic_ns() - int(IPC_PRESSURED_COLLECTION_SECONDS * 1e9) - 10_000_000,
        "records": (_record(1),),
    }])
    assert proxy._effective_collection_window_locked() == 0.
    proxy._pending[0]["enqueued_ns"] = monotonic_ns()
    assert proxy._effective_collection_window_locked() == IPC_PRESSURED_COLLECTION_SECONDS


def test_pressured_ipc_keeps_8ms_window_for_non_urgent_core_without_early_wake(tmp_path):
    from time import monotonic_ns
    from app.market_data.shared_index_admission_continuation import CORE_ADMISSION_ENQUEUED_NS
    from app.market_data.shared_index_recorder_process import IPC_URGENT_CORE_QUEUE_AGE_NS
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = _new(tmp_path)
    proxy.start()
    try:
        with proxy._condition:
            proxy._collection_pressure.active = True
            t1 = proxy.submit_admission(record("options", 0))
            assert proxy._effective_collection_window_locked() == .008
            t2 = proxy.submit_admission(record("futures", 0))
            assert proxy._effective_collection_window_locked() == .008
            token = CORE_ADMISSION_ENQUEUED_NS.set(monotonic_ns() - IPC_URGENT_CORE_QUEUE_AGE_NS - 1)
            try:
                t3 = proxy.submit_admission(record("spot", 0))
            finally:
                CORE_ADMISSION_ENQUEUED_NS.reset(token)
            assert proxy._effective_collection_window_locked() == .002
        for ticket in (t1, t2, t3):
            assert ticket.result(5) == (True, None)
        _wait(lambda: proxy.recorder_snapshot()["sqlite_committed"] == 3)
    finally:
        proxy.close()


def _signal_shutdown_owner(pipe, path):
    import signal
    from dataclasses import replace

    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    proxy = _new(Path(path))
    proxy.start()
    base = _record(0)
    records = [replace(base, timestamp_ns=base.timestamp_ns + i, ltp=100+i)
               for i in range(32)]
    tickets = [proxy.submit_batch_admission(tuple(records[i:i+4]))
               for i in range(0, len(records), 4)]
    pipe.send((proxy.recorder_snapshot()["process_pid"], base.timestamp_ns))
    if not stop.wait(10):
        raise RuntimeError("main process did not receive SIGTERM")
    proxy.close(timeout=10)
    pipe.send([ticket.result(timeout=1) for ticket in tickets])
    pipe.close()


@pytest.mark.skipif(os.name != "posix", reason="POSIX process signal regression")
def test_main_sigterm_drains_real_child_and_reconciles_fifo(tmp_path):
    import signal

    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe(duplex=False)
    outer = ctx.Process(target=_signal_shutdown_owner, args=(child, str(tmp_path)))
    outer.start()
    child.close()
    try:
        assert parent.poll(10)
        pid, start = parent.recv()
        assert pid != outer.pid
        # systemd mixed sends TERM only to the main PID, not its child.
        os.kill(outer.pid, signal.SIGTERM)
        assert parent.poll(15)
        assert parent.recv() == [(True, None)] * 8
        outer.join(5)
        assert outer.exitcode == 0
        rows = []
        for path in tmp_path.glob("journal_????_??_??.sqlite3"):
            with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
                rows.extend(db.execute("SELECT sequence, timestamp_ns FROM data_catalog "
                                       "WHERE source='shared-index-runner' ORDER BY sequence"))
        assert [stamp for _, stamp in sorted(rows)] == list(range(start, start+32))
        assert len({seq for seq, _ in rows}) == 32
        with SharedIndexDurableSpool(tmp_path / "journal.spool"):
            pass
    finally:
        if outer.is_alive():
            outer.kill()
        outer.join(5)
        outer.close()
        parent.close()


def _hung_close_child(pipe, *args):
    _send(pipe, ("ready", ({"recorder": {"running": True, "failed": False}}, {"committed_sequence": 0})))
    while True:
        command, data = _receive(pipe)
        if command == "append":
            _send(pipe, ("ack", (len(data), None)))
        elif command == "close":
            if args[-1]:
                _send(pipe, ("closed", None))
            sleep(30)
        elif command == "status":
            _send(pipe, ("status", ({"recorder": {"running": True, "failed": False}}, {"committed_sequence": 0})))


@pytest.mark.parametrize("ack_close", [False, True])
def test_close_hung_child_is_fenced_and_reaped_even_after_close_ack(tmp_path, ack_close):
    proxy = _new(tmp_path, _child_target=_hung_close_child, checkpoint_delay_ms=int(ack_close))
    proxy.start()
    ticket = proxy.submit_batch_admission((_record(1),))
    assert ticket.result(timeout=5) == (True, None)
    started = monotonic()
    with pytest.raises(SpoolRecorderError, match="close"):
        proxy.close(timeout=2)
    assert monotonic() - started < 3
    assert proxy._process is None and proxy._io is None and proxy._watchdog is None
    assert ticket.result(timeout=1) == (True, None)


@pytest.mark.skipif(os.name != "posix", reason="POSIX process signal regression")
def test_child_sigterm_is_not_mistaken_for_graceful_ipc_close(tmp_path):
    import signal

    proxy = _new(tmp_path)
    proxy.start()
    try:
        assert proxy.admit(_record(1))
        _wait(lambda: _count_events(tmp_path) == 1)
        os.kill(proxy.recorder_snapshot()["process_pid"], signal.SIGTERM)
        _wait(lambda: proxy.recorder_snapshot()["failed"])
        with pytest.raises(SpoolRecorderError):
            proxy.admit(_record(2))
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()
    assert _count_events(tmp_path) == 1
    assert proxy._process is None
    with SharedIndexDurableSpool(tmp_path / "journal.spool"):
        pass


def _close_budget_child(pipe, *_args):
    _send(pipe, ("ready", ({"recorder": {"running": True, "failed": False}}, {"committed_sequence": 0})))
    while True:
        command, data = _receive(pipe)
        if command == "close":
            if not 10 < data <= 20:
                _send(pipe, ("error", "parent did not propagate graceful drain budget"))
            else:
                _send(pipe, ("closed", None))
            return
        if command == "status":
            _send(pipe, ("status", ({"recorder": {"running": True, "failed": False}}, {"committed_sequence": 0})))


def test_shutdown_propagates_parent_drain_budget_not_10s_journal_default(tmp_path):
    proxy = _new(tmp_path, _child_target=_close_budget_child)
    proxy.start()
    proxy.close(timeout=20)
    assert proxy._process is None


def _stalled_startup_stage_child(pipe, *_args):
    _send(pipe, ("startup_stage", "OPEN_REPOSITORY"))
    _send(pipe, ("startup_stage", "SCAN_RECEIVE_IDENTITIES"))
    sleep(30)


def test_startup_progress_is_not_ready_and_survives_timeout(tmp_path):
    proxy = _new(tmp_path, _child_target=_stalled_startup_stage_child,
                 startup_timeout_seconds=2)
    errors = []
    def start():
        try:
            proxy.start()
        except SpoolRecorderError as exc:
            errors.append(str(exc))
    thread = Thread(target=start)
    thread.start()
    try:
        _wait(lambda: proxy.recorder_snapshot()["startup_stage"] == "SCAN_RECEIVE_IDENTITIES")
        assert proxy.recorder_snapshot()["running"] is False
        with pytest.raises(SpoolRecorderError, match="not accepting"):
            proxy.submit_admission(_record(1))
        thread.join(4)
        assert not thread.is_alive()
        assert errors == ["durable recorder startup deadline exceeded at SCAN_RECEIVE_IDENTITIES"]
        sample = proxy.recorder_snapshot()
        assert sample["running"] is False and sample["failed"] is True
        assert sample["last_fence_evidence"]["startup_stage"] == "SCAN_RECEIVE_IDENTITIES"
        assert "READY" not in sample["startup_stages_ms"]
        assert sample["startup_elapsed_ms"] == sample["last_fence_evidence"]["startup_elapsed_ms"]
        assert proxy._process is None and proxy._io is None
    finally:
        thread.join(4)
        with pytest.raises(SpoolRecorderError):
            proxy.close()


def test_live_only_actual_startup_reports_ordered_stage_evidence(tmp_path):
    proxy = _new(tmp_path, live_only=True)
    try:
        proxy.start()
        sample = proxy.recorder_snapshot()
        stages = sample["startup_stages_ms"]
        assert list(stages) == [
            "SPAWNING", "OPEN_REPOSITORY", "OPEN_CONSUMER_CHECKPOINTS",
            "OPEN_SEQUENCE_COORDINATOR", "SCAN_SEQUENCE_WATERMARKS",
            "SCAN_RECEIVE_IDENTITIES", "OPEN_VALIDATE_SPOOL",
            "VALIDATE_SPOOL_CHECKPOINT", "SEED_RECEIVE_ALLOCATOR",
            "START_RECORDER", "INITIAL_STATUS", "READY",
        ]
        assert list(stages.values()) == sorted(stages.values())
        assert sample["startup_stage"] == "READY"
        assert sample["startup_elapsed_ms"] == stages["READY"]
        assert sample["running"] is True and sample["failed"] is False
        assert proxy.try_external_replay_manifest() is None
        assert proxy.admit(_record(1))
        _wait(lambda: _count_events(tmp_path) == 1)
    finally:
        proxy.close()


def _false_ready_progress_child(pipe, *_args):
    _send(pipe, ("startup_stage", "READY"))
    sleep(30)


def test_progress_cannot_forge_recorder_ready(tmp_path):
    proxy = _new(tmp_path, _child_target=_false_ready_progress_child)
    try:
        with pytest.raises(SpoolRecorderError, match="progress cannot authorize readiness"):
            proxy.start()
        assert proxy.recorder_snapshot()["running"] is False
        assert proxy.recorder_snapshot()["startup_stage"] == "SPAWNING"
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()


def test_control_plane_startup_isolates_real_child_timeout_and_recovers_same_owner(tmp_path):
    from unittest.mock import Mock
    from app.market_data.shared_index_recorder_process import _recorder_child
    from app.market_data.shared_index_recovery_controller import (
        recover_shared_index_recorder, start_shared_index_recorder_isolated,
    )

    proxy = _new(tmp_path, _child_target=_stalled_startup_stage_child,
                 startup_timeout_seconds=2, live_only=True)
    try:
        # The control plane now returns scheduling acceptance, not READY.
        # Wait for the actual bounded child failure without extending the
        # production startup deadline or authorizing a premature ACK.
        assert start_shared_index_recorder_isolated(proxy, app_logger=Mock())
        startup = proxy._background_start_thread
        assert startup is not None
        assert not proxy.recorder_snapshot()["running"]
        startup.join(5)
        assert not startup.is_alive()
        failed = proxy.recorder_snapshot()
        assert failed["last_fence_evidence"]["startup_stage"] == "SCAN_RECEIVE_IDENTITIES"
        assert failed["failed"] and not failed["running"]
        assert proxy._process is None
        with pytest.raises(SpoolRecorderError):
            proxy.submit_admission(_record(1))
        # Test-only change of child target simulates resolved storage stall.
        # The journal object and exclusive ownership lifetime remain the same.
        proxy._child_target = _recorder_child
        assert recover_shared_index_recorder(proxy) == (False, True)
        ready = proxy.recorder_snapshot()
        assert ready["running"] and ready["startup_stage"] == "READY"
        assert ready["process_generation"] == failed["process_generation"] + 1
        assert proxy.admit(_record(1))
        _wait(lambda: _count_events(tmp_path) == 1)
    finally:
        if proxy.recorder_snapshot()["failed"]:
            with pytest.raises(SpoolRecorderError):
                proxy.close()
        else:
            proxy.close()


@pytest.mark.parametrize("segmented_spool", [False, True])
def test_pipelined_ipc_coalesces_backlog_and_preserves_exact_fifo(tmp_path, segmented_spool):
    proxy = _new(tmp_path, spool_segmented=segmented_spool, live_only=False, external_replay_enabled=True)
    proxy.start()
    try:
        total_records = 320
        tickets = []
        for start in range(1, total_records + 1, 16):
            batch = tuple(_record(i) for i in range(start, start + 16))
            tickets.append(proxy.submit_batch_admission(batch))
        assert all(ticket.result(10) == (True, None) for ticket in tickets)
        snap = proxy.recorder_snapshot()
        assert snap["ipc_acked"] == total_records
        assert snap["ipc_rejected"] == 0
        assert snap["ipc_max_batch"] <= 64
        assert snap["append_fsync_count"] <= snap["ipc_batches"]
        _wait(lambda: _count_events(tmp_path) == total_records, timeout=10)
        import json, sqlite3
        rows = []
        for shard in Path(tmp_path).glob("journal_????_??_??.sqlite3"):
            with sqlite3.connect(shard) as conn:
                rows.extend(conn.execute(
                    "SELECT sequence, payload_json FROM data_catalog WHERE source='shared-index-runner' ORDER BY sequence"
                ))
        ltps = [json.loads(payload)["ltp"] for _, payload in sorted(rows)]
        assert ltps == [100 + i for i in range(1, total_records + 1)]
    finally:
        proxy.close()


def test_pipelined_ipc_fences_all_inflight_batches_on_blocked_ack_timeout(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=100,
                 ack_timeout_seconds=0.35, ipc_capacity=256)
    proxy.start()
    try:
        tickets = [
            proxy.submit_batch_admission(tuple(_record(i) for i in range(start, start + 16)))
            for start in (1, 17, 33, 49, 65, 81)
        ]
        for ticket in tickets:
            with pytest.raises(SpoolRecorderError, match="deadline exceeded"):
                ticket.result(5)
        snap = proxy.recorder_snapshot()
        assert snap["failed"]
        assert snap["ipc_ack_timeouts"] >= 1
        assert snap["ipc_uncertain"] > 0
        assert snap["ipc_in_flight"] == 0 and snap["ipc_pending"] == 0
    finally:
        with pytest.raises(SpoolRecorderError):
            proxy.close()

