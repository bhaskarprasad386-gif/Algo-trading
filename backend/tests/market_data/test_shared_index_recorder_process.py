"""Actual spawned-process ownership, ACK, crash and restart regressions."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep, time_ns
from types import SimpleNamespace
import multiprocessing
import os
import sqlite3

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_recorder_process import (
    SharedIndexRecorderProcess, _receive, _send,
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
            with proxy._condition:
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


def test_ack_only_exchange_does_not_refresh_status_sample_age(tmp_path):
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=10,
                 ack_timeout_seconds=3.)
    proxy.start()
    try:
        assert proxy.admit(_record(1))
        # The fake child ACK includes no status sample.
        snap = proxy.recorder_snapshot()
        assert snap["status_age_seconds"] > snap["ipc_last_reply_age_seconds"]
        assert snap["ipc_watchdog_wakes"] > 0
        assert snap["ipc_watchdog_max_lateness_ns"] >= 0
    finally:
        proxy.close()
    snap = proxy.recorder_snapshot()
    assert not snap["ipc_worker_alive"] and not snap["ipc_deadline_watchdog_alive"]


def test_confirmed_slow_ack_adapts_bounded_collection_preserving_atomic_receipts(tmp_path):
    # Fake IPC child is an existing test double; it delays a confirmed
    # response by 20ms. No production durability or timeouts are mocked.
    proxy = _new(tmp_path, _child_target=_fake_child, checkpoint_delay_ms=2)
    proxy.start()
    try:
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_pressure_collection_active"] is False
        first = proxy.submit_admission(_record(1))
        first.result(3)
        assert proxy.recorder_snapshot()["ipc_pressure_collection_active"] is True
        # Entire groups remain atomic across the adaptive collection boundary.
        batches = [proxy.submit_batch_admission(tuple(_record(i+j) for j in range(3)))
                   for i in range(2, 48, 3)]
        for ticket in batches:
            ticket.result(3)
        snapshot = proxy.recorder_snapshot()
        assert snapshot["ipc_pressure_collection_batches"] >= 1
        assert snapshot["ipc_pressure_collection_records"] == len(batches) * 3
        assert snapshot["ipc_acked"] == 1 + len(batches) * 3
        assert snapshot["ipc_uncertain"] == snapshot["ipc_ack_timeouts"] == 0
        assert snapshot["ipc_pending"] == snapshot["ipc_in_flight"] == 0
    finally:
        proxy.close()
