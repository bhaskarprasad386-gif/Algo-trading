from __future__ import annotations

import time
from pathlib import Path
from threading import Event

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SpoolRecorderError
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder


def _record(token: str = "NIFTY", timestamp_ns: int | None = None, provider_sequence_number: int | None = None) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", token),
        symbol=token,
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=timestamp_ns or time.time_ns(),
        provider_sequence_number=provider_sequence_number,
        provider_session_id="angel-session-test" if provider_sequence_number is not None else None,
        ltp=25000.0,
        oi=1000,
        volume=500,
        underlying="NIFTY",
        received_at_wall_ns=time.time_ns(),
    )


def _wait_until(predicate, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    assert predicate(), "condition did not become true before timeout"




@pytest.mark.parametrize(
    "checkpoint",
    [
        '{"offset": 0}',
        '{"version": 2, "offset": 0}',
        '{"version": true, "offset": 0}',
        '{"version": 1.0, "offset": 0}',
        '{"version": 1, "offset": true}',
        '{"version": 1, "offset": -1}',
        '{"version": 1, "offset": 0, "unexpected": "field"}',
        '[]',
        'null',
        '{invalid-json',
    ],
)
def test_spool_checkpoint_rejects_unknown_or_malformed_schema(tmp_path, checkpoint):
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder.checkpoint_path = tmp_path / "invalid.checkpoint"
    recorder.checkpoint_path.write_text(checkpoint, encoding="utf-8")

    with pytest.raises(SpoolRecorderError, match="spool checkpoint is corrupt"):
        recorder._load_checkpoint()


def test_spool_checkpoint_accepts_current_version_and_nonnegative_offset(tmp_path):
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder.checkpoint_path = tmp_path / "valid.checkpoint"
    recorder.checkpoint_path.write_text('{"version": 1, "offset": 4096}', encoding="utf-8")

    assert recorder._load_checkpoint() == 4096




@pytest.mark.parametrize("offset", [True, False, -1, 1.5, "12", None])
def test_spool_checkpoint_save_rejects_invalid_offsets(tmp_path, offset):
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder.checkpoint_path = tmp_path / "invalid-save.checkpoint"

    with pytest.raises(ValueError, match="checkpoint offset must be a non-negative integer"):
        recorder._save_checkpoint(offset)

    assert not recorder.checkpoint_path.exists()




@pytest.mark.parametrize(
    "body,envelope_extra",
    [
        ({"version": True, "payload": {"id": "x"}}, {}),
        ({"version": 1.0, "payload": {"id": "x"}}, {}),
        ({"version": 1, "payload": {"id": "x"}, "extra": 1}, {}),
        ({"version": 1, "payload": []}, {}),
        ({"version": 1, "payload": {"id": "x"}}, {"unexpected": "field"}),
    ],
)
def test_spool_decoder_rejects_noncanonical_frame_schema(body, envelope_extra):
    import hashlib
    from app.market_data.shared_index_durable_spool import (
        SharedIndexDurableSpool,
        SpoolCorruptionError,
    )

    envelope = {
        "body": body,
        "sha256": hashlib.sha256(SharedIndexDurableSpool._canonical(body)).hexdigest(),
        **envelope_extra,
    }
    raw = SharedIndexDurableSpool._canonical(envelope)

    with pytest.raises(SpoolCorruptionError):
        SharedIndexDurableSpool._decode_frame(raw)


def test_spool_decoder_rejects_checksum_mismatch():
    from app.market_data.shared_index_durable_spool import (
        SharedIndexDurableSpool,
        SpoolCorruptionError,
    )

    raw = SharedIndexDurableSpool._canonical({
        "body": {"version": 1, "payload": {"id": "tampered"}},
        "sha256": "0" * 64,
    })
    with pytest.raises(SpoolCorruptionError, match="checksum mismatch"):
        SharedIndexDurableSpool._decode_frame(raw)


def test_spool_decoder_accepts_current_canonical_frame():
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    payload = {"id": "valid", "receive_identity_ns": 123456789}
    assert SharedIndexDurableSpool._decode_frame(
        SharedIndexDurableSpool._frame(payload).rstrip(b"\n")
    ) == payload




def test_spool_replay_requires_exact_frame_boundary_and_valid_range(tmp_path):
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    spool = SharedIndexDurableSpool(str(tmp_path / "replay-cursor.spool"))
    try:
        first_offset = spool.append({"id": "first"})
        second_offset = spool.append({"id": "second"})
        end_offset = spool.snapshot()["bytes"]

        assert first_offset == 0
        assert [payload for _offset, payload in spool.replay(after_offset=second_offset)] == [
            {"id": "second"}
        ]
        assert list(spool.replay(after_offset=end_offset)) == []
        with pytest.raises(ValueError, match="frame boundary"):
            list(spool.replay(after_offset=second_offset + 1))
        with pytest.raises(ValueError, match="exceeds spool size"):
            list(spool.replay(after_offset=end_offset + 1))
    finally:
        spool.close()


def test_spool_compaction_rejects_cursor_inside_frame_without_mutating_log(tmp_path):
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    spool = SharedIndexDurableSpool(str(tmp_path / "compact-boundary.spool"))
    try:
        spool.append({"id": "first"})
        spool.append({"id": "second"})
        before = spool.snapshot()["bytes"]

        with pytest.raises(ValueError, match="frame boundary"):
            spool.compact_prefix(1)

        assert spool.snapshot()["bytes"] == before
        assert [payload for _offset, payload in spool.replay()] == [
            {"id": "first"}, {"id": "second"}
        ]
    finally:
        spool.close()



def test_spool_fsync_runs_on_dedicated_append_worker(tmp_path, monkeypatch):
    from threading import current_thread

    journal = SharedIndexObservationJournal(
        str(tmp_path / "append-worker.sqlite3"),
        spool_path=str(tmp_path / "append-worker.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    original = recorder.spool.append_many
    writer_threads = []

    def observe_writer(payloads):
        writer_threads.append(current_thread().name)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", observe_writer)
    caller_thread = current_thread().name
    try:
        recorder.append(_record(token="APPEND-WORKER"))
        assert writer_threads == ["shared-index-spool-append"]
        assert writer_threads[0] != caller_thread
        snapshot = recorder.snapshot()
        assert snapshot["append_queue_capacity"] > 0
        assert snapshot["spool_appended"] == 1
        assert snapshot["append_fsync_count"] == 1
        assert snapshot["append_fsync_max_ns"] > 0
        assert snapshot["append_queue_wait_max_ns"] >= 0
    finally:
        journal.close(timeout=3.0)


def test_concurrent_spool_appends_keep_receive_identity_in_frame_order(tmp_path):
    from threading import Barrier, Thread

    journal = SharedIndexObservationJournal(
        str(tmp_path / "append-order.sqlite3"),
        spool_path=str(tmp_path / "append-order.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    count = 24
    barrier = Barrier(count)
    errors = []

    def append_one(index):
        try:
            barrier.wait(timeout=2.0)
            recorder.append(_record(
                token=f"NIFTY-{index}",
                timestamp_ns=time.time_ns() + index,
            ))
        except Exception as exc:
            errors.append(exc)

    workers = [Thread(target=append_one, args=(index,)) for index in range(count)]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=5.0)
        assert all(not worker.is_alive() for worker in workers)
        assert errors == []
        frames = list(recorder.spool.replay())
        receive_ids = [payload["receive_identity_ns"] for _offset, payload in frames]
        assert len(receive_ids) == count
        assert receive_ids == sorted(receive_ids)
        assert len(set(receive_ids)) == count
    finally:
        journal.close(timeout=2.0)


def test_spool_admission_updates_live_state_while_sqlite_recorder_is_blocked(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "live.sqlite3"),
        spool_path=str(tmp_path / "live.spool"),
        spool_batch_wait_seconds=0.0,
    )
    entered = Event()
    release = Event()
    original = journal._commit_admission_batch

    def blocked(requests):
        entered.set()
        assert release.wait(5.0)
        return original(requests)

    monkeypatch.setattr(journal, "_commit_admission_batch", blocked)
    journal.start()
    state = SharedIndexMarketDataState(admit=journal.admit)
    stamp = time.time_ns()
    records = [_record(timestamp_ns=stamp+i, provider_sequence_number=i+1) for i in range(10)]
    try:
        assert state.on_record(records[0]) is True
        assert entered.wait(2.0)
        # Historical SQL is deliberately blocked, yet subsequent live
        # observations cross the fsynced ingress and update the cache.
        for record in records[1:]:
            assert state.on_record(record) is True
            assert state.latest(record.instrument.value) is record
        recorder = journal.snapshot()["recorder"]
        assert recorder["sqlite_committed"] == 0
        assert recorder["spool_appended"] == len(records)
        assert recorder["historical_materialization_count"] == 0
    finally:
        release.set()
        try:
            _wait_until(lambda: journal.snapshot()["recorder"]["sqlite_committed"] == len(records), timeout=5)
            recorder = journal.snapshot()["recorder"]
            assert recorder["historical_materialization_count"] == len(records)
            assert recorder["historical_materialization_clock_invalid_count"] == 0
            assert recorder["sqlite_duplicates"] == 0
        finally:
            journal.close(timeout=5.0)


def test_spool_replays_uncommitted_frames_after_process_restart(tmp_path):
    db = str(tmp_path / "restart.sqlite3")
    spool = str(tmp_path / "restart.spool")
    first = SharedIndexObservationJournal(db, spool_path=spool)
    record = _record()
    assert first.admit(record) is True
    # Simulate process loss before the background recorder starts: the fsynced
    # spool frame is durable, while the SQLite journal is still empty.
    first.close(timeout=2.0)

    recovered = SharedIndexObservationJournal(db, spool_path=spool)
    recovered.start()
    try:
        _wait_until(lambda: recovered.snapshot()["recorder"]["sqlite_committed"] == 1)
        page = recovered.replay_arrivals_page(instrument=record.instrument.value, limit=10)
        assert len(page["events"]) == 1
        assert page["events"][0].payload["ltp"] == record.ltp
        assert recovered.snapshot()["recorder"]["pending_bytes"] == 0
    finally:
        recovered.close(timeout=3.0)



def _durable_admit_then_exit_without_cleanup(db_path, spool_path, ready):
    """Child-process target: acknowledge one fsynced frame, then simulate SIGKILL."""
    import os

    journal = SharedIndexObservationJournal(db_path, spool_path=spool_path)
    accepted = journal.admit(_record(token="PROCESS-CRASH-REPLAY"))
    ready.set()
    # Deliberately bypass journal.close(), worker drains, and Python finalizers.
    os._exit(0 if accepted else 2)


def test_fsynced_callback_recovers_after_real_process_exit(tmp_path):
    import multiprocessing

    context = multiprocessing.get_context("fork")
    ready = context.Event()
    db = str(tmp_path / "process-crash.sqlite3")
    spool = str(tmp_path / "process-crash.spool")
    child = context.Process(
        target=_durable_admit_then_exit_without_cleanup,
        args=(db, spool, ready),
    )
    child.start()
    recovered = None
    try:
        assert ready.wait(5.0), "child did not finish durable callback admission"
        child.join(timeout=5.0)
        assert not child.is_alive(), "child did not exit after durable acknowledgement"
        assert child.exitcode == 0

        # Opening the same spool proves the OS released the process-owner lease.
        # Recovery must commit the fsynced frame even though the writer process
        # exited without closing the journal or running its background recorder.
        recovered = SharedIndexObservationJournal(db, spool_path=spool)
        recovered.start()
        _wait_until(
            lambda: recovered.snapshot()["recorder"]["sqlite_committed"] == 1
        )
        events = recovered.replay_arrivals_page(
            instrument="NSE:NSE:PROCESS-CRASH-REPLAY", limit=10
        )["events"]
        assert len(events) == 1
        assert events[0].payload["symbol"] == "PROCESS-CRASH-REPLAY"
        assert recovered.snapshot()["recorder"]["pending_bytes"] == 0
    finally:
        if child.is_alive():
            child.terminate()
            child.join(timeout=2.0)
        if recovered is not None:
            recovered.close(timeout=3.0)


def test_replay_after_sqlite_commit_before_checkpoint_is_idempotent(tmp_path, monkeypatch):
    db = str(tmp_path / "checkpoint-crash.sqlite3")
    spool = str(tmp_path / "checkpoint-crash.spool")
    first = SharedIndexObservationJournal(db, spool_path=spool, spool_batch_wait_seconds=0.0)
    record = _record()
    original_save = first._spool_recorder._save_checkpoint
    failed = Event()

    def fail_checkpoint(_offset):
        failed.set()
        raise OSError("simulated checkpoint fsync failure")

    monkeypatch.setattr(first._spool_recorder, "_save_checkpoint", fail_checkpoint)
    first.start()
    assert first.admit(record) is True
    assert failed.wait(2.0)
    _wait_until(lambda: first.snapshot()["recorder"]["failed"])
    first.close(timeout=2.0)

    recovered = SharedIndexObservationJournal(db, spool_path=spool, spool_batch_wait_seconds=0.0)
    recovered.start()
    try:
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            recorder_state = recovered.snapshot()["recorder"]
            if recorder_state["sqlite_duplicates"] >= 1 or recorder_state["failed"]:
                break
            time.sleep(0.005)
        recorder_state = recovered.snapshot()["recorder"]
        assert recorder_state["sqlite_duplicates"] >= 1 or recorder_state["failed"], recorder_state
        assert not recorder_state["failed"], recorder_state["error"]
        assert recorder_state["sqlite_duplicates"] >= 1, recorder_state
        rows = recovered.replay_arrivals_page(instrument=record.instrument.value, limit=10)["events"]
        assert len(rows) == 1
        assert rows[0].payload["journal_received_at_ns"] > 0
    finally:
        recovered.close(timeout=3.0)


def test_recorder_failure_fences_new_spool_admissions(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "failed.sqlite3"),
        spool_path=str(tmp_path / "failed.spool"),
        spool_batch_wait_seconds=0.0,
    )

    def fail(_requests):
        raise OSError("simulated sqlite disk full")

    monkeypatch.setattr(journal, "_commit_admission_batch", fail)
    journal.start()
    try:
        assert journal.admit(_record()) is True
        _wait_until(lambda: journal.snapshot()["recorder"]["failed"])
        with pytest.raises(SpoolRecorderError, match="recorder failed"):
            journal.admit(_record(timestamp_ns=time.time_ns() + 1))
        # Failed SQLite persistence does not delete the acknowledged spool frame.
        assert journal.snapshot()["recorder"]["pending_bytes"] > 0
    finally:
        journal.close(timeout=2.0)


def test_failed_recorder_can_retry_from_durable_checkpoint(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "retry.sqlite3"),
        spool_path=str(tmp_path / "retry.spool"),
        spool_batch_wait_seconds=0.0,
    )
    original = journal._commit_admission_batch
    attempts = 0

    def fail_once(requests):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("simulated transient SQLite disk error")
        return original(requests)

    monkeypatch.setattr(journal, "_commit_admission_batch", fail_once)
    record = _record()
    journal.start()
    try:
        assert journal.admit(record) is True
        _wait_until(lambda: journal.snapshot()["recorder"]["failed"])
        assert journal.snapshot()["recorder"]["pending_bytes"] > 0

        assert journal.retry_spool_recorder() is True
        _wait_until(
            lambda: journal.snapshot()["recorder"]["sqlite_committed"]
            + journal.snapshot()["recorder"]["sqlite_duplicates"] == 1
        )
        recorder = journal.snapshot()["recorder"]
        assert recorder["failed"] is False
        assert recorder["pending_bytes"] == 0
        events = journal.replay_arrivals_page(
            instrument=record.instrument.value, limit=10
        )["events"]
        assert len(events) == 1
        assert attempts >= 2
    finally:
        journal.close(timeout=3.0)


def test_spool_capacity_exhaustion_rejects_before_live_state_acceptance(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "full.sqlite3"),
        spool_path=str(tmp_path / "full.spool"),
        spool_max_bytes=128,
    )
    state = SharedIndexMarketDataState(admit=journal.admit)
    record = _record()
    try:
        assert state.on_record(record) is False
        assert state.latest(record.instrument.value) is None
        assert state.snapshot()["durable_admitted_ticks"] == 0
        assert state.snapshot()["durable_admission_errors"] == 1
    finally:
        journal.close(timeout=2.0)


def test_provider_session_sequence_deduplicates_spool_callbacks(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "provider-identity.sqlite3"),
        spool_path=str(tmp_path / "provider-identity.spool"),
        spool_batch_wait_seconds=0.0,
    )
    first = _record(timestamp_ns=time.time_ns(), provider_sequence_number=77)
    second = _record(
        timestamp_ns=first.timestamp_ns + 1_000_000,
        provider_sequence_number=77,
    )
    journal.start()
    try:
        assert journal.admit(first) is True
        assert journal.admit(second) is True
        _wait_until(
            lambda: journal.snapshot()["recorder"]["sqlite_committed"]
            + journal.snapshot()["recorder"]["sqlite_duplicates"] == 2
        )
        metrics = journal.snapshot()["recorder"]
        assert metrics["sqlite_committed"] == 1
        assert metrics["sqlite_duplicates"] == 1
        events = journal.replay_arrivals_page(instrument=first.instrument.value, limit=10)["events"]
        assert len(events) == 1
    finally:
        journal.close(timeout=3.0)


def test_concurrent_callbacks_share_one_fsync_group_and_wait_for_durable_ack(tmp_path, monkeypatch):
    from threading import Barrier, Thread

    journal = SharedIndexObservationJournal(
        str(tmp_path / "group-commit.sqlite3"),
        spool_path=str(tmp_path / "group-commit.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    recorder._append_batch_wait_seconds = 0.02
    original = recorder.spool.append_many
    calls = []

    def observed_append_many(payloads):
        calls.append(len(payloads))
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", observed_append_many)
    count = 6
    barrier = Barrier(count)
    offsets = [None] * count
    errors = []

    def append_one(index):
        try:
            barrier.wait(timeout=2.0)
            offsets[index] = recorder.append(_record(
                token=f"GROUP-{index}",
                timestamp_ns=time.time_ns() + index,
            ))
        except Exception as exc:
            errors.append(exc)

    workers = [Thread(target=append_one, args=(index,)) for index in range(count)]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=5.0)
        assert all(not worker.is_alive() for worker in workers)
        assert errors == []
        assert all(offset is not None for offset in offsets)
        assert len(calls) < count
        assert sum(calls) == count
        frames = list(recorder.spool.replay())
        assert len(frames) == count
        receive_ids = [payload["receive_identity_ns"] for _offset, payload in frames]
        assert receive_ids == sorted(receive_ids)
        metrics = recorder.snapshot()
        assert metrics["spool_appended"] == count
        assert metrics["spool_append_batches"] == len(calls)
        assert metrics["max_spool_append_batch_size"] > 1
    finally:
        journal.close(timeout=3.0)




def test_receive_identity_reservation_does_not_hold_callback_append_lock(tmp_path, monkeypatch):
    from threading import Thread

    journal = SharedIndexObservationJournal(
        str(tmp_path / "identity-lock.sqlite3"),
        spool_path=str(tmp_path / "identity-lock.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    coordinator = recorder._identity_coordinator
    assert coordinator is not None
    entered = Event()
    release = Event()
    original_reserve = coordinator.reserve_range

    def blocked_reserve(**kwargs):
        entered.set()
        assert release.wait(2.0)
        return original_reserve(**kwargs)

    monkeypatch.setattr(coordinator, "reserve_range", blocked_reserve)
    errors = []

    def append_one(token):
        try:
            recorder.append(_record(token=token, timestamp_ns=time.time_ns()))
        except Exception as exc:
            errors.append(exc)

    first = Thread(target=append_one, args=("IDENTITY-LOCK-1",))
    second = Thread(target=append_one, args=("IDENTITY-LOCK-2",))
    try:
        first.start()
        assert entered.wait(1.0)
        second.start()
        # The second callback must be able to enqueue while the append worker
        # is blocked reserving the first batch's durable identities.
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            with recorder._append_condition:
                queued = len(recorder._append_pending)
            if queued == 1:
                break
            time.sleep(0.005)
        assert queued == 1
        assert second.is_alive()
    finally:
        release.set()
        first.join(timeout=3.0)
        second.join(timeout=3.0)
        journal.close(timeout=3.0)
    assert not first.is_alive()
    assert not second.is_alive()
    assert errors == []

def test_durable_receive_identity_survives_recorder_recreation_and_uncommitted_spool(tmp_path, monkeypatch):
    journal_path = str(tmp_path / "identity-restart.sqlite3")
    spool_path = str(tmp_path / "identity-restart.spool")

    first = SharedIndexObservationJournal(journal_path, spool_path=spool_path)
    first_recorder = first._spool_recorder
    assert first_recorder is not None
    try:
        first_recorder.append(_record(token="IDENTITY-FIRST"))
        first_frames = list(first_recorder.spool.replay())
        first_identity = first_frames[-1][1]["receive_identity_ns"]
        # Do not start the SQLite replay worker: this models a durable spool
        # frame surviving a process restart before its journal transaction.
    finally:
        first.close(timeout=3.0)

    # Simulate a wall-clock rollback before restart. The durable allocator
    # and surviving spool identity must still prevent reuse.
    import app.market_data.shared_index_observation_journal as journal_module

    monkeypatch.setattr(journal_module, "time_ns", lambda: 1)
    second = SharedIndexObservationJournal(journal_path, spool_path=spool_path)
    second_recorder = second._spool_recorder
    assert second_recorder is not None
    try:
        second_recorder.append(_record(token="IDENTITY-SECOND"))
        frames = list(second_recorder.spool.replay())
        identities = [payload["receive_identity_ns"] for _offset, payload in frames]
        assert len(identities) == 2
        assert identities[0] == first_identity
        assert identities[1] > identities[0]
        assert len(set(identities)) == 2
        assert all(
            payload["received_at_ns"] > 0
            for _offset, payload in frames
        )
    finally:
        second.close(timeout=3.0)



@pytest.mark.parametrize("live_only", [False, True])
def test_receive_identity_allocator_migrates_from_persisted_daily_shard(tmp_path, live_only):
    journal_path = str(tmp_path / "identity-migration.sqlite3")
    first_spool_path = str(tmp_path / "identity-migration-first.spool")

    first = SharedIndexObservationJournal(journal_path, spool_path=first_spool_path)
    first_recorder = first._spool_recorder
    assert first_recorder is not None
    try:
        first.start()
        first_recorder.append(_record(token="IDENTITY-PERSISTED"))
        _wait_until(lambda: first_recorder.snapshot()["sqlite_committed"] == 1)
        first_identity = next(first_recorder.spool.replay())[1]["receive_identity_ns"]
    finally:
        first.close(timeout=3.0)

    # Simulate first deployment of the durable receive-ID ledger after the
    # prior process has persisted identities in the daily journal shard.
    ledger = tmp_path / "identity-migration_arrival_sequence.sqlite3"
    lock = tmp_path / "identity-migration_arrival_sequence.lock"
    for candidate in (
        ledger,
        Path(f"{ledger}-wal"),
        Path(f"{ledger}-shm"),
        lock,
    ):
        try:
            candidate.unlink()
        except FileNotFoundError:
            pass

    second = SharedIndexObservationJournal(
        journal_path,
        spool_path=str(tmp_path / "identity-migration-second.spool"),
        _spool_live_only=live_only,
        _spool_exclusive_append=live_only,
    )
    second_recorder = second._spool_recorder
    assert second_recorder is not None
    try:
        second_recorder.append(_record(token="IDENTITY-AFTER-MIGRATION"))
        identity = next(second_recorder.spool.replay())[1]["receive_identity_ns"]
        assert identity > first_identity
    finally:
        second.close(timeout=3.0)


def test_spool_receive_identity_is_independent_from_wall_clock_ingestion_time(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "identity-clock.sqlite3"),
        spool_path=str(tmp_path / "identity-clock.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    try:
        recorder.append(_record(token="IDENTITY-CLOCK"))
        _offset, payload = next(recorder.spool.replay())
        assert payload["receive_identity_ns"] > 0
        assert payload["received_at_ns"] > 0
        assert payload["receive_identity_ns"] != payload["received_at_ns"]
    finally:
        journal.close(timeout=3.0)


def test_spool_append_queue_is_bounded_and_rejects_without_fencing(tmp_path, monkeypatch):
    from threading import Thread

    journal = SharedIndexObservationJournal(
        str(tmp_path / "bounded-append.sqlite3"),
        spool_path=str(tmp_path / "bounded-append.spool"),
        spool_append_queue_capacity=1,
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    entered = Event()
    release = Event()
    original = recorder.spool.append_many

    def blocked_append_many(payloads):
        entered.set()
        assert release.wait(2.0)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked_append_many)
    result = []
    worker = Thread(target=lambda: result.append(recorder.append(_record())))
    try:
        worker.start()
        assert entered.wait(1.0)
        with pytest.raises(SpoolRecorderError, match="append queue is full"):
            recorder.append(_record(timestamp_ns=time.time_ns() + 1))
        snapshot = recorder.snapshot()
        assert snapshot["append_queue_capacity"] == 1
        assert snapshot["append_in_flight"] == 1
        assert snapshot["append_queue_overflows"] == 1
        assert snapshot["append_queue_high_watermark"] == 1
        # Saturation rejects only this callback; it must not poison the recorder.
        assert snapshot["failed"] is False
    finally:
        release.set()
        worker.join(timeout=3.0)
        journal.close(timeout=3.0)
    assert not worker.is_alive()
    assert len(result) == 1
    assert recorder.snapshot()["failed"] is False


def test_spool_capacity_rejection_does_not_fence_recorder(tmp_path, monkeypatch):
    from app.market_data.shared_index_durable_spool import SpoolFullError

    journal = SharedIndexObservationJournal(
        str(tmp_path / "capacity-retry.sqlite3"),
        spool_path=str(tmp_path / "capacity-retry.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    original = recorder.spool.append_many
    calls = 0

    def reject_once(payloads):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise SpoolFullError("simulated temporary spool capacity exhaustion")
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", reject_once)
    try:
        with pytest.raises(SpoolRecorderError, match="SpoolFullError"):
            recorder.append(_record())
        snapshot = recorder.snapshot()
        assert snapshot["failed"] is False
        assert snapshot["spool_capacity_rejections"] == 1
        assert recorder.append(_record(timestamp_ns=time.time_ns() + 1)) >= 0
        assert recorder.snapshot()["failed"] is False
    finally:
        journal.close(timeout=3.0)


@pytest.mark.parametrize("exclusive_append", [False, True])
def test_compaction_failure_retries_from_reset_checkpoint_idempotently(tmp_path, monkeypatch, exclusive_append):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "compact-retry.sqlite3"),
        spool_path=str(tmp_path / "compact-retry.spool"),
        spool_batch_wait_seconds=0.0, _spool_exclusive_append=exclusive_append,
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    record = _record()
    original_compact = recorder.spool.compact_prefix
    try:
        assert recorder.append(record) >= 0
        # Use an actual frame boundary and force compaction with a small test
        # threshold rather than mocking a re-encoded frame's physical size.
        monkeypatch.setattr(recorder, "COMPACTION_THRESHOLD_BYTES", 1)
        # Exclusive IPC has no view of the parent's pending queue. Exercise
        # the mandatory pressure path, not speculative idle compaction.
        monkeypatch.setattr(recorder, "COMPACTION_PRESSURE_BYTES", 1)

        def fail_compaction(_offset):
            raise OSError("injected compaction failure after checkpoint reset")

        monkeypatch.setattr(recorder.spool, "compact_prefix", fail_compaction)
        recorder.start()
        _wait_until(
            lambda: recorder.snapshot()["failed"]
            and recorder._thread is not None
            and not recorder._thread.is_alive()
        )
        assert recorder._cursor == 0
        timing = recorder.snapshot()
        assert timing["legacy_compaction_count"] == 1
        assert timing["legacy_compaction_error_count"] == 1
        assert timing["legacy_compaction_deferred_count"] == 0
        assert timing["legacy_compaction_total_ns"] >= timing["legacy_compaction_max_ns"] > 0
        assert recorder.checkpoint_path.read_text(encoding="utf-8") == '{"offset": 0, "version": 1}'
        monkeypatch.setattr(recorder.spool, "compact_prefix", original_compact)
        assert recorder.retry_after_failure() is True
        _wait_until(
            lambda: recorder.snapshot()["sqlite_duplicates"] >= 1
            and not recorder.snapshot()["failed"]
        )
        assert recorder.snapshot()["pending_bytes"] == 0
        events = journal.replay_arrivals_page(instrument=record.instrument.value, limit=10)["events"]
        assert len(events) == 1
    finally:
        monkeypatch.setattr(recorder.spool, "compact_prefix", original_compact)
        journal.close(timeout=3.0)



def test_spool_partial_write_is_rolled_back_before_retry(tmp_path, monkeypatch):
    import os
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    spool = SharedIndexDurableSpool(str(tmp_path / "partial-write-rollback.spool"))
    original_write = os.write
    injected = False

    def partial_then_fail(fd, data):
        nonlocal injected
        if fd == spool._fd and not injected:
            injected = True
            original_write(fd, data[: max(1, len(data) // 2)])
            raise OSError("injected write failure after partial frame")
        return original_write(fd, data)

    monkeypatch.setattr(os, "write", partial_then_fail)
    try:
        with pytest.raises(OSError, match="injected write failure"):
            spool.append({"id": "must-rollback"})
        assert injected is True
        assert spool.snapshot()["bytes"] == 0
        assert spool.snapshot()["failed"] is False
        assert spool.append({"id": "retry-after-rollback"}) == 0
        assert [payload for _offset, payload in spool.replay()] == [
            {"id": "retry-after-rollback"}
        ]
    finally:
        spool.close()



def test_journal_fsync_failure_never_acknowledges_or_publishes_live_state(
    tmp_path, monkeypatch
):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "journal-fsync-failure.sqlite3"),
        spool_path=str(tmp_path / "journal-fsync-failure.spool"),
        spool_batch_wait_seconds=0.0,
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    state = SharedIndexMarketDataState(admit=journal.admit)
    record = _record(token="FSYNC-REJECTED")
    original_append_many = recorder.spool.append_many
    calls = 0

    def fail_durable_append(payloads):
        nonlocal calls
        calls += 1
        raise OSError("injected journal fsync failure")

    monkeypatch.setattr(recorder.spool, "append_many", fail_durable_append)
    try:
        # The callback must not be acknowledged and live state must not publish
        # when the durable append worker cannot complete its fsync operation.
        assert state.on_record(record) is False
        assert state.latest(record.instrument.value) is None
        assert state.snapshot()["durable_admitted_ticks"] == 0
        assert state.snapshot()["durable_admission_errors"] == 1
        assert calls == 1
        assert recorder.snapshot()["failed"] is True
        assert recorder.snapshot()["spool_appended"] == 0
        assert list(recorder.spool.replay()) == []
    finally:
        journal.close(timeout=3.0)

def test_spool_fsync_failure_rolls_back_unacknowledged_group(tmp_path, monkeypatch):
    import os
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    spool = SharedIndexDurableSpool(str(tmp_path / "fsync-rollback.spool"))
    original_fsync = os.fsync
    injected = False

    def fail_first_spool_fsync(fd):
        nonlocal injected
        if fd == spool._fd and not injected:
            injected = True
            raise OSError("injected fsync failure")
        return original_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_first_spool_fsync)
    try:
        with pytest.raises(OSError, match="injected fsync failure"):
            spool.append_many([{"id": "group-a"}, {"id": "group-b"}])
        assert injected is True
        assert spool.snapshot()["bytes"] == 0
        assert spool.snapshot()["failed"] is False
        assert spool.append({"id": "after-fsync-rollback"}) == 0
        assert [payload for _offset, payload in spool.replay()] == [
            {"id": "after-fsync-rollback"}
        ]
    finally:
        spool.close()



def test_spool_rollback_failure_fences_future_admission(tmp_path, monkeypatch):
    import os
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    spool = SharedIndexDurableSpool(str(tmp_path / "rollback-failure.spool"))
    original_write = os.write
    original_truncate = os.ftruncate

    def partial_then_fail(fd, data):
        if fd == spool._fd:
            original_write(fd, data[: max(1, len(data) // 2)])
            raise OSError("injected append failure")
        return original_write(fd, data)

    def fail_rollback(fd, length):
        if fd == spool._fd:
            raise OSError("injected rollback failure")
        return original_truncate(fd, length)

    monkeypatch.setattr(os, "write", partial_then_fail)
    monkeypatch.setattr(os, "ftruncate", fail_rollback)
    try:
        with pytest.raises(OSError, match="rollback was not durable"):
            spool.append({"id": "uncertain-outcome"})
        snapshot = spool.snapshot()
        assert snapshot["failed"] is True
        assert "rollback could not be made durable" in snapshot["error"]
        with pytest.raises(RuntimeError, match="durable spool is fenced"):
            spool.append({"id": "must-reject"})
    finally:
        monkeypatch.undo()
        spool.close()



def test_spool_fences_after_compaction_replace_directory_fsync_failure(tmp_path, monkeypatch):
    import os
    import stat

    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    spool = SharedIndexDurableSpool(str(tmp_path / "compact-dir-fsync.spool"))
    original_fsync = os.fsync
    first_offset = spool.append({"id": "committed-prefix"})
    second_offset = spool.append({"id": "retained-tail"})
    injected = False

    def fail_directory_fsync(fd):
        nonlocal injected
        if stat.S_ISDIR(os.fstat(fd).st_mode) and not injected:
            injected = True
            raise OSError("injected directory fsync failure after replace")
        return original_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_directory_fsync)
    try:
        with pytest.raises(OSError, match="directory fsync failure"):
            spool.compact_prefix(second_offset)

        snapshot = spool.snapshot()
        assert injected is True
        assert snapshot["failed"] is True
        assert "directory durability is unknown" in snapshot["error"]
        # The replacement inode is already visible and readable, but no new
        # durable admission may be acknowledged until restart/recovery.
        assert [payload for _offset, payload in spool.replay()] == [
            {"id": "retained-tail"}
        ]
        with pytest.raises(RuntimeError, match="durable spool is fenced"):
            spool.append({"id": "must-not-append"})
    finally:
        monkeypatch.undo()
        spool.close()



def test_spool_recovery_rejects_complete_frame_corruption_without_truncating_prefix(tmp_path):
    from app.market_data.shared_index_durable_spool import (
        SharedIndexDurableSpool,
        SpoolCorruptionError,
    )

    path = tmp_path / "complete-frame-corruption.spool"
    spool = SharedIndexDurableSpool(str(path))
    try:
        first = spool.append({"id": "valid-prefix"})
        second = spool.append({"id": "corrupt-complete-frame"})
        third = spool.append({"id": "valid-suffix"})
        frames = list(spool.replay())
        assert [payload["id"] for _offset, payload in frames] == [
            "valid-prefix", "corrupt-complete-frame", "valid-suffix"
        ]
        assert first == 0 and second > first and third > second
    finally:
        spool.close()

    raw = bytearray(path.read_bytes())
    # Corrupt a byte in the second complete JSON frame while retaining its
    # newline delimiter. Recovery must fail closed, not mistake it for a torn
    # tail and silently truncate valid later data.
    second_start = raw.find(b"\n") + 1
    second_end = raw.find(b"\n", second_start)
    assert second_start > 0 and second_end > second_start
    raw[second_start + (second_end - second_start) // 2] ^= 1
    path.write_bytes(raw)
    before = path.read_bytes()

    with pytest.raises(SpoolCorruptionError):
        SharedIndexDurableSpool(str(path))

    assert path.read_bytes() == before



@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True, "1"])
def test_spool_recorder_close_rejects_invalid_deadline_without_partial_shutdown(tmp_path, timeout):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "invalid-close.spool"),
        lambda _rows: (),
    )
    with pytest.raises(ValueError, match="finite and positive"):
        recorder.close(timeout=timeout)
    assert recorder._closing is False
    assert recorder._closed is False
    recorder.close(timeout=2.0)
    assert recorder._closed is True


def test_append_worker_failure_releases_waiter_and_recovers_after_retry(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "append-worker-retry.sqlite3"),
        spool_path=str(tmp_path / "append-worker-retry.spool"),
        spool_batch_wait_seconds=0.0,
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    coordinator = recorder._identity_coordinator
    assert coordinator is not None
    original_reserve = coordinator.reserve_range
    attempts = 0

    def fail_once(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("injected receive-identity reservation failure")
        return original_reserve(**kwargs)

    monkeypatch.setattr(coordinator, "reserve_range", fail_once)
    try:
        with pytest.raises(SpoolRecorderError, match="append worker failed"):
            recorder.append(_record(token="APPEND-FAIL-ONCE"))

        failed = recorder.snapshot()
        assert failed["failed"] is True
        assert failed["append_queue_depth"] == 0
        assert failed["append_in_flight"] == 0
        assert failed["recorder_errors"] >= 1

        # Recovery restarts the SQLite replay worker; the next callback lazily
        # starts a fresh append worker rather than waiting on the retired one.
        assert recorder.retry_after_failure() is True
        recorder.append(_record(token="APPEND-AFTER-RETRY"))
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        recovered = recorder.snapshot()
        assert recovered["failed"] is False
        assert recovered["append_queue_depth"] == 0
        assert recovered["append_in_flight"] == 0
        events = journal.replay_arrivals_page(
            instrument="NSE:NSE:APPEND-AFTER-RETRY", limit=10
        )["events"]
        assert len(events) == 1
    finally:
        journal.close(timeout=3.0)

def test_shutdown_timeout_can_be_retried_after_inflight_durable_append_finishes(
    tmp_path, monkeypatch
):
    from threading import Event, Thread

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "retryable-close.spool"),
        lambda _rows: (),
        append_batch_wait_seconds=0.0,
    )
    entered = Event()
    release = Event()
    original_append_many = recorder.spool.append_many
    outcomes = []

    def blocked_append_many(payloads):
        entered.set()
        assert release.wait(2.0), "test did not release the durable append worker"
        return original_append_many(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked_append_many)

    def append_one():
        try:
            outcomes.append(("ok", recorder.append(_record(token="CLOSE-IN-FLIGHT"))))
        except Exception as exc:
            outcomes.append(("error", exc))

    caller = Thread(target=append_one)
    caller.start()
    try:
        assert entered.wait(2.0), "append worker did not enter durable write"
        with pytest.raises(TimeoutError, match="append worker did not drain"):
            recorder.close(timeout=0.05)

        # Timed-out shutdown fences new admissions but must retain the live
        # spool descriptor and allow the already-enqueued durable request to
        # finish. A second close then completes the original shutdown.
        assert recorder._closing is True
        assert recorder._closed is False
        release.set()
        caller.join(timeout=2.0)
        assert not caller.is_alive()
        assert len(outcomes) == 1
        assert outcomes[0][0] == "ok"
        assert list(recorder.spool.replay())[0][1]["record"]["symbol"] == "CLOSE-IN-FLIGHT"

        recorder.close(timeout=2.0)
        assert recorder._closed is True
        assert recorder.spool.snapshot()["closed"] is True
    finally:
        release.set()
        caller.join(timeout=2.0)
        if not recorder._closed:
            recorder.close(timeout=2.0)


def test_journal_shutdown_timeout_preserves_inflight_callback_ack_and_can_retry(
    tmp_path, monkeypatch
):
    from threading import Event, Thread

    journal = SharedIndexObservationJournal(
        str(tmp_path / "journal-close-retry.sqlite3"),
        spool_path=str(tmp_path / "journal-close-retry.spool"),
        spool_batch_wait_seconds=0.0,
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    entered = Event()
    release = Event()
    outcomes = []
    original_append_many = recorder.spool.append_many

    def blocked_append_many(payloads):
        entered.set()
        assert release.wait(2.0), "test did not release the durable append worker"
        return original_append_many(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked_append_many)

    def admit_one():
        try:
            outcomes.append(("ok", journal.admit(_record(token="JOURNAL-CLOSE-IN-FLIGHT"))))
        except Exception as exc:
            outcomes.append(("error", exc))

    caller = Thread(target=admit_one)
    caller.start()
    try:
        assert entered.wait(2.0), "durable append worker did not enter blocked write"
        with pytest.raises(TimeoutError, match="append worker did not drain"):
            journal.close(timeout=0.05)

        assert journal._closing is True
        assert journal._closed is False
        release.set()
        caller.join(timeout=2.0)
        assert not caller.is_alive()
        assert outcomes == [("ok", True)]

        journal.close(timeout=3.0)
        assert journal._closed is True
        assert recorder.spool.snapshot()["closed"] is True
    finally:
        release.set()
        caller.join(timeout=2.0)
        if not journal._closed:
            journal.close(timeout=3.0)


def test_spool_shutdown_timeout_fences_recovery_until_actual_close(tmp_path, monkeypatch):
    from threading import Thread

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "shutdown-fence.spool"),
        lambda rows: tuple(True for _ in rows),
        append_batch_wait_seconds=0.0,
    )
    entered, release = Event(), Event()
    original = recorder.spool.append_many
    outcomes = []

    def blocked_append(payloads):
        entered.set()
        assert release.wait(3.0)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked_append)
    worker = Thread(target=lambda: outcomes.append(recorder.append(_record())))
    worker.start()
    try:
        assert entered.wait(1.0)
        with pytest.raises(TimeoutError, match="append worker"):
            recorder.close(timeout=0.05)
        with pytest.raises(RuntimeError, match="closing or closed"):
            recorder.start()
        with pytest.raises(RuntimeError, match="closing or closed"):
            recorder.retry_after_failure()
        assert recorder._closing
        assert not recorder._closed
    finally:
        release.set()
        worker.join(timeout=2.0)
        recorder.close(timeout=3.0)
    assert len(outcomes) == 1
    assert recorder._closed


def test_receive_identity_blocks_are_durable_disjoint_and_amortized(tmp_path):
    from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator

    base = tmp_path / "leased-identities.sqlite3"
    coordinator = SQLiteArrivalSequenceCoordinator(base)
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "leased-a.spool"), lambda rows: tuple(True for _ in rows),
        append_batch_wait_seconds=0.0, identity_coordinator=coordinator,
        receive_identity_block_size=8, minimum_receive_identity_ns=100,
    )
    second = None
    try:
        for index in range(3):
            recorder.append(_record(token=f"LEASE-A-{index}"))
        first_metrics = recorder.snapshot()
        assert first_metrics["identity_reservation_count"] == 1
        assert first_metrics["identity_consumed_ids"] == 3
        assert first_metrics["receive_identity_cache_remaining"] == 5
        assert first_metrics["identity_cached_groups"] == 2
        first_high = coordinator.latest_reserved_sequence(
            source="shared-index-receive-identity", timeframe="tick"
        )
        assert first_high == 108
        # Another spool owner drawing from the same ledger must receive a
        # disjoint block even while the first owner has cached IDs.
        second = SharedIndexSpoolRecorder(
            str(tmp_path / "leased-b.spool"), lambda rows: tuple(True for _ in rows),
            append_batch_wait_seconds=0.0, identity_coordinator=coordinator,
            receive_identity_block_size=8,
        )
        second.append(_record(token="LEASE-B"))
        second_id = next(second.spool.replay())[1]["receive_identity_ns"]
        assert second_id > first_high
        for index in range(3, 10):
            recorder.append(_record(token=f"LEASE-A-{index}"))
        identities = [payload["receive_identity_ns"] for _, payload in recorder.spool.replay()]
        assert len(identities) == len(set(identities)) == 10
        assert identities == sorted(identities)
        assert second_id not in identities
        assert recorder.snapshot()["identity_reservation_count"] == 2
        high = coordinator.latest_reserved_sequence(
            source="shared-index-receive-identity", timeframe="tick"
        )
    finally:
        if second is not None:
            second.close()
        recorder.close()
    # Reopening must burn, not reuse, the unused range permanently.
    reopened = SharedIndexSpoolRecorder(
        str(tmp_path / "leased-a.spool"), lambda rows: tuple(True for _ in rows),
        append_batch_wait_seconds=0.0,
        identity_coordinator=SQLiteArrivalSequenceCoordinator(base),
        receive_identity_block_size=8,
    )
    try:
        reopened.append(_record(token="LEASE-REOPEN"))
        all_ids = [payload["receive_identity_ns"] for _, payload in reopened.spool.replay()]
        assert all_ids[:-1] == identities
        assert all_ids[-1] > high
    finally:
        reopened.close()


def test_spool_replay_uses_physical_frame_end_and_never_decodes_page_twice(tmp_path):
    import json
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool

    path = tmp_path / "formatted.spool"
    payloads = [
        {"record": _record(token=f"PHYSICAL-{index}").as_dict(),
         "received_at_ns": 100 + index, "receive_identity_ns": 200 + index}
        for index in range(2)
    ]
    # A complete, checksum-valid frame can have different envelope whitespace.
    # A reconstructed canonical length is not a reliable checkpoint offset.
    first = (json.dumps(json.loads(SharedIndexDurableSpool._frame(payloads[0])),
                        ensure_ascii=True, separators=(", ", ": ")) + "\n").encode()
    second = SharedIndexDurableSpool._frame(payloads[1])
    assert len(first) != len(SharedIndexDurableSpool._frame(payloads[0]))
    path.write_bytes(first + second)
    committed = []
    recorder = SharedIndexSpoolRecorder(
        str(path), lambda rows: committed.extend(rows) or tuple(True for _ in rows),
        batch_size=4, batch_wait_seconds=0.001,
    )
    try:
        frames = list(recorder.spool.replay_with_offsets())
        assert [(start, end) for start, end, _ in frames] == [
            (0, len(first)), (len(first), len(first) + len(second)),
        ]
        assert list(recorder.spool.replay(after_offset=len(first))) == [(len(first), payloads[1])]
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 2)
        metrics = recorder.snapshot()
        assert metrics["checkpoint_offset"] == len(first) + len(second)
        assert metrics["pending_bytes"] == 0
        assert metrics["replay_frames_read"] == 2
        assert [row["receive_identity_ns"] for row in committed] == [200, 201]
        assert [row["record"].symbol for row in committed] == ["PHYSICAL-0", "PHYSICAL-1"]
    finally:
        recorder.close()


def test_receive_identity_block_refill_failure_fences_without_acknowledging(tmp_path, monkeypatch):
    from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator

    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "refill.sqlite3")
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "refill.spool"), lambda rows: tuple(True for _ in rows),
        append_batch_wait_seconds=0.0, identity_coordinator=coordinator,
        receive_identity_block_size=2, minimum_receive_identity_ns=100,
    )
    original = coordinator.reserve_range
    try:
        recorder.append(_record(token="FIRST"))
        recorder.append(_record(token="SECOND"))

        def reserve_then_fail(**kwargs):
            original(**kwargs)
            raise RuntimeError("reservation committed before fault")

        monkeypatch.setattr(coordinator, "reserve_range", reserve_then_fail)
        with pytest.raises(SpoolRecorderError, match="append worker failed"):
            recorder.append(_record(token="NOT-ACKNOWLEDGED"))
        assert recorder.snapshot()["failed"] is True
        assert recorder.snapshot()["spool_appended"] == 2
        assert len(list(recorder.spool.replay())) == 2
        burned_high = coordinator.latest_reserved_sequence(
            source="shared-index-receive-identity", timeframe="tick"
        )
        monkeypatch.setattr(coordinator, "reserve_range", original)
        assert recorder.retry_after_failure() is True
        recorder.append(_record(token="AFTER-RECOVERY"))
        identities = [payload["receive_identity_ns"] for _, payload in recorder.spool.replay()]
        assert identities[-1] > burned_high
        assert len(identities) == len(set(identities)) == 3
    finally:
        recorder.close()


def test_spool_commit_window_coalesces_append_wakes_without_delaying_ack(tmp_path, monkeypatch):
    """Append wakes must not collapse the background commit window."""
    from threading import Event

    entered, release = Event(), Event()
    committed = []
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "coalescing.spool"),
        lambda rows: (committed.append(tuple(r["record"].symbol for r in rows))
                      or tuple(True for _ in rows)),
        batch_size=8, batch_wait_seconds=.012,
    )
    original_wait = recorder._stop.wait

    def collection_wait(seconds):
        assert seconds == .012
        entered.set()
        assert release.wait(2)
        return original_wait(0)

    monkeypatch.setattr(recorder._stop, "wait", collection_wait)
    try:
        recorder.append(_record(token="FIRST"))
        recorder.start()
        assert entered.wait(2)
        # Three independent durable ACKs while SQLite is intentionally paused.
        for token in ("SECOND", "THIRD", "FOURTH"):
            recorder.append(_record(token=token))
        assert recorder.snapshot()["spool_appended"] == 4
        assert committed == []
        release.set()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 4)
        metrics = recorder.snapshot()
        assert committed == [("FIRST", "SECOND", "THIRD", "FOURTH")]
        assert metrics["commit_coalesced_frames"] == 3
        assert metrics["checkpoint_writes"] == metrics["batches"] == 1
        assert metrics["replay_frames_read"] == 4
        assert metrics["pending_bytes"] == 0
        assert metrics["sqlite_commit_total_ns"] >= metrics["sqlite_commit_max_ns"] > 0
        assert metrics["checkpoint_sync_total_ns"] >= metrics["checkpoint_sync_max_ns"] > 0
    finally:
        release.set()
        recorder.close()


def test_retirement_interrupts_commit_collection_but_drains_durable_frames(tmp_path, monkeypatch):
    committed = []
    entered = Event()
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "retirement.spool"),
        lambda rows: (committed.extend(r["record"].symbol for r in rows)
                      or tuple(True for _ in rows)),
        batch_size=8, batch_wait_seconds=60,
    )
    original_wait = recorder._stop.wait

    def tracked_wait(seconds):
        entered.set()
        return original_wait(seconds)

    monkeypatch.setattr(recorder._stop, "wait", tracked_wait)
    try:
        recorder.append(_record(token="DURABLE"))
        recorder.start()
        assert entered.wait(2)
        recorder.close(timeout=2)
        assert committed == ["DURABLE"]
        assert recorder._load_checkpoint() > 0
    finally:
        recorder.close()


def test_ready_append_group_flushes_without_waiting_for_full_64_frame_batch(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    # An artificial long timer proves the ready-group threshold—not a
    # wall-clock sleep—triggers the flush. No result is visible before fsync.
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "ready-group.spool"), lambda rows: tuple(True for _ in rows),
        append_batch_wait_seconds=60,
    )
    count = recorder.APPEND_READY_GROUP_SIZE
    barrier = Barrier(count)
    fsync_entered, release = Event(), Event()
    original_append_many = recorder.spool.append_many
    calls = []

    def gated_append_many(payloads):
        calls.append(len(payloads))
        fsync_entered.set()
        assert release.wait(2)
        return original_append_many(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", gated_append_many)
    def append(index):
        barrier.wait(2)
        return recorder.append(_record(token=f"READY-{index}"))

    try:
        with ThreadPoolExecutor(max_workers=count) as pool:
            futures = [pool.submit(append, index) for index in range(count)]
            try:
                assert fsync_entered.wait(2)
                assert not any(f.done() for f in futures)
                assert calls == [count]
            finally:
                release.set()
            assert len({f.result(timeout=2) for f in futures}) == count
        assert recorder.snapshot()["append_fsync_count"] == 1
        assert len(list(recorder.spool.replay())) == count
    finally:
        release.set()
        recorder.close()


def test_production_checkpoint_coalesces_committed_batches_without_reclaiming(tmp_path):
    """SQL progress is real; the recovery watermark is deliberately behind it."""
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "cadence.spool"), lambda rows: tuple(True for _ in rows),
        batch_size=1, batch_wait_seconds=0, checkpoint_interval_seconds=1,
        checkpoint_max_frames=3,
    )
    try:
        for i in range(2):
            recorder.append(_record(token=f"CADENCE-{i}"))
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 2)
        before = recorder.snapshot()
        assert before["checkpoint_writes"] == 0
        assert before["checkpoint_offset"] == 0
        assert before["committed_offset"] > 0
        assert before["checkpoint_dirty_frames"] == 2
        assert before["pending_bytes"] == before["checkpoint_lag_bytes"] > 0
        assert before["sqlite_pending_bytes"] == 0
        recorder.append(_record(token="CADENCE-2"))
        _wait_until(lambda: recorder.snapshot()["checkpoint_writes"] == 1)
        after = recorder.snapshot()
        assert after["checkpoint_lag_bytes"] == 0
        assert after["checkpoint_dirty_frames"] == 0
        assert after["checkpoint_offset"] == recorder._load_checkpoint()
        assert len(list(recorder.spool.replay())) == 3  # no reclamation
        recorder.append(_record(token="CADENCE-3"))
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 4)
        recorder.close(timeout=2)
        assert recorder._load_checkpoint() > after["checkpoint_offset"]
    finally:
        recorder.close()


def test_idle_checkpoint_cadence_flushes_even_without_new_ticks(tmp_path):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "idle-checkpoint.spool"), lambda rows: tuple(True for _ in rows),
        batch_wait_seconds=0, checkpoint_interval_seconds=.1,
    )
    try:
        recorder.start()
        recorder.append(_record(token="IDLE-CHECKPOINT"))
        _wait_until(lambda: recorder.snapshot()["checkpoint_writes"] == 1)
        assert recorder.snapshot()["pending_bytes"] == 0
        assert recorder.snapshot()["sqlite_committed"] == 1
    finally:
        recorder.close()


def test_coalesced_checkpoint_failure_retries_from_confirmed_cursor(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "cadence-retry.sqlite3"),
        spool_path=str(tmp_path / "cadence-retry.spool"),
        spool_batch_size=1, spool_batch_wait_seconds=0,
        spool_checkpoint_interval_seconds=1, spool_checkpoint_max_frames=2,
    )
    recorder = journal._spool_recorder
    save = recorder._save_checkpoint
    try:
        journal.start()
        journal.admit(_record(token="FIRST-COMMIT"))
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        def fail(offset):
            raise OSError("checkpoint publication failed")
        monkeypatch.setattr(recorder, "_save_checkpoint", fail)
        journal.admit(_record(token="SECOND-COMMIT"))
        _wait_until(lambda: recorder.snapshot()["failed"] and not recorder._thread.is_alive())
        assert recorder.snapshot()["checkpoint_offset"] == 0
        assert recorder.snapshot()["checkpoint_lag_bytes"] > 0
        monkeypatch.setattr(recorder, "_save_checkpoint", save)
        assert recorder.retry_after_failure()
        _wait_until(lambda: recorder.snapshot()["sqlite_duplicates"] == 2)
        assert len(journal.replay_all_arrivals_page(limit=10)["events"]) == 2
        assert recorder.snapshot()["checkpoint_offset"] > 0
    finally:
        monkeypatch.setattr(recorder, "_save_checkpoint", save)
        journal.close()


def test_compaction_resets_persisted_cursor_even_with_coalesced_checkpoint(tmp_path, monkeypatch):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "cadence-compact.spool"), lambda rows: tuple(True for _ in rows),
        batch_wait_seconds=0, checkpoint_interval_seconds=1,
    )
    monkeypatch.setattr(recorder, "COMPACTION_THRESHOLD_BYTES", 1)
    original = recorder.spool.compact_prefix
    seen = []
    def check_reset(offset):
        assert recorder._load_checkpoint() == 0
        assert recorder.snapshot()["checkpoint_offset"] == 0
        seen.append(offset)
        return original(offset)
    monkeypatch.setattr(recorder.spool, "compact_prefix", check_reset)
    try:
        recorder.append(_record(token="COMPACT-CADENCE"))
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        assert seen and recorder.snapshot()["spool_compactions"] == 1
        timing = recorder.snapshot()
        assert timing["legacy_compaction_count"] == 1
        assert timing["legacy_compaction_deferred_count"] == 0
        assert timing["legacy_compaction_error_count"] == 0
        assert timing["legacy_compaction_total_ns"] == timing["legacy_compaction_max_ns"] > 0
        assert timing["legacy_compaction_cpu_total_ns"] == timing["legacy_compaction_cpu_max_ns"] > 0
        assert recorder.snapshot()["pending_bytes"] == 0
        assert recorder.snapshot()["checkpoint_lag_bytes"] == 0
    finally:
        recorder.close()


def test_legacy_compaction_deferral_restores_checkpoint_and_reports_timing(tmp_path, monkeypatch):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "deferred-compaction.spool"), lambda rows: tuple(True for _ in rows),
        batch_wait_seconds=0,
    )
    monkeypatch.setattr(recorder, "COMPACTION_THRESHOLD_BYTES", 1)
    monkeypatch.setattr(recorder.spool, "compact_prefix", lambda offset: 0)
    try:
        recorder.append(_record(token="DEFERRED-COMPACTION"))
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        timing = recorder.snapshot()
        assert timing["legacy_compaction_count"] == 1
        assert timing["legacy_compaction_deferred_count"] == 1
        assert timing["legacy_compaction_error_count"] == 0
        assert timing["spool_compactions"] == 0
        assert timing["pending_bytes"] == 0
        assert recorder._load_checkpoint() == timing["committed_offset"] > 0
    finally:
        recorder.close()


def test_writer_fences_late_fsync_even_if_waiting_partition_is_descheduled(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import app.market_data.shared_index_spool_recorder as module

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "late-ack.spool"), lambda rows: tuple(True for _ in rows),
        append_ack_timeout_seconds=.03, append_batch_wait_seconds=0,
    )
    entered, release = Event(), Event()
    original = recorder.spool.append_many

    class DescheduledWaiter(Event):
        def wait(self, timeout=None):
            # The waiting partition cannot enforce its timer while descheduled.
            # Only the writer's independent deadline can suppress this ACK.
            return super().wait(2.0)

    def delayed_append(payloads):
        entered.set()
        assert release.wait(2.0)
        return original(payloads)

    monkeypatch.setattr(module, "Event", DescheduledWaiter)
    monkeypatch.setattr(recorder.spool, "append_many", delayed_append)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(recorder.append, _record("LATE"))
            try:
                assert entered.wait(1.0)
                time.sleep(.06)
            finally:
                release.set()
            with pytest.raises(SpoolRecorderError, match="deadline exceeded"):
                result.result(timeout=2.0)
        assert len(list(recorder.spool.replay())) == 1
        _wait_until(lambda: recorder.snapshot()["append_in_flight"] == 0)
        state = recorder.snapshot()
        assert state["append_ack_timeout_count"] == 1
        assert state["append_late_durable_count"] == 1
        assert state["failed"]
    finally:
        release.set()
        recorder.close()


@pytest.mark.parametrize("exclusive_append", [False, True])
def test_background_commit_failure_during_fsync_never_acknowledges_new_live_record(tmp_path, monkeypatch, exclusive_append):
    from concurrent.futures import ThreadPoolExecutor
    commit_entered, fail_commit = Event(), Event()
    append_entered, release_append = Event(), Event()
    calls = []

    def commit(rows):
        commit_entered.set()
        assert fail_commit.wait(2.0)
        raise RuntimeError("injected SQLite commit failure")

    recorder = SharedIndexSpoolRecorder(str(tmp_path / "commit-race.spool"), commit,
                                        append_batch_wait_seconds=0, exclusive_append=exclusive_append)
    original = recorder.spool.append_many

    def gated_append(payloads):
        calls.append(len(payloads))
        if len(calls) == 2:
            append_entered.set()
            assert release_append.wait(2.0)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", gated_append)
    try:
        recorder.append(_record("FIRST"))
        recorder.start()
        assert commit_entered.wait(1.0)
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(recorder.append, _record("SECOND"))
            try:
                assert append_entered.wait(1.0)
                fail_commit.set()
                _wait_until(lambda: recorder.snapshot()["failed"])
            finally:
                release_append.set()
            with pytest.raises(SpoolRecorderError, match="injected SQLite commit failure"):
                result.result(timeout=2.0)
        assert len(list(recorder.spool.replay())) == 2
        state = recorder.snapshot()
        assert state["spool_appended"] == 2
        assert state["append_late_durable_count"] == 1
        assert state["failed"]
    finally:
        fail_commit.set()
        release_append.set()
        recorder.close()


def test_existing_queue_age_consumes_collection_budget_during_previous_fsync(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    first_entered, release_first = Event(), Event()
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "oldest-queue.spool"), lambda rows: tuple(True for _ in rows),
        append_batch_wait_seconds=.02,
    )
    original = recorder.spool.append_many
    calls = []

    def append_many(payloads):
        calls.append(len(payloads))
        if len(calls) == 1:
            first_entered.set()
            assert release_first.wait(2.0)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", append_many)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(recorder.append, _record("FIRST"))
            try:
                assert first_entered.wait(1.0)
                old_wait = recorder._append_condition.wait

                def no_new_collection_window(timeout=None):
                    if release_first.is_set() and timeout is not None:
                        raise AssertionError("old queued request got a second collection window")
                    return old_wait(timeout)

                monkeypatch.setattr(recorder._append_condition, "wait", no_new_collection_window)
                second = pool.submit(recorder.append, _record("SECOND"))
                _wait_until(lambda: recorder.snapshot()["append_queue_depth"] == 1)
                time.sleep(.04)
            finally:
                release_first.set()
            assert first.result(timeout=2.0) < second.result(timeout=2.0)
            assert calls == [1, 1]
    finally:
        release_first.set()
        recorder.close()



def test_timeout_during_identity_reservation_cancels_unstarted_physical_append(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    entered, release = Event(), Event()
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "prewrite-timeout.spool"), lambda rows: tuple(True for _ in rows),
        append_ack_timeout_seconds=.05, append_batch_wait_seconds=0,
    )
    original = recorder._reserve_receive_identities

    def delayed_reservation(count):
        entered.set()
        assert release.wait(2.0)
        return original(count)

    monkeypatch.setattr(recorder, "_reserve_receive_identities", delayed_reservation)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(recorder.append, _record("PREWRITE"))
            try:
                assert entered.wait(1.0)
                with pytest.raises(SpoolRecorderError, match="deadline exceeded"):
                    result.result(timeout=1.0)
            finally:
                release.set()
        _wait_until(lambda: recorder.snapshot()["append_in_flight"] == 0)
        state = recorder.snapshot()
        assert state["append_cancelled_before_write_count"] == 1
        assert state["spool_appended"] == 0
        assert state["append_fsync_count"] == 0
        assert list(recorder.spool.replay()) == []
    finally:
        release.set()
        recorder.close()


def test_legacy_exclusive_ipc_owner_group_drains_without_second_queue(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "exclusive-legacy.spool"), lambda rows: (True,) * len(rows),
        exclusive_append=True, max_pending_append_requests=8,
    )
    original = recorder.spool.append_many
    entered, release = Event(), Event()

    def held(rows):
        entered.set()
        assert release.wait(2.0)
        return original(rows)

    monkeypatch.setattr(recorder.spool, "append_many", held)
    try:
        with pytest.raises(SpoolRecorderError, match="queue is full"):
            recorder.append_records(tuple(_record(str(i)) for i in range(9)))
        with ThreadPoolExecutor(max_workers=1) as pool:
            ack = pool.submit(recorder.append_records, tuple(_record(str(i)) for i in range(8)))
            try:
                assert entered.wait(1.0)
                snapshot = recorder.snapshot()
                assert snapshot["append_in_flight"] == 8
                assert not snapshot["append_worker_alive"]
                assert snapshot["append_execution"] == "EXCLUSIVE_IPC_OWNER"
                assert snapshot["append_queue_depth"] == 0
                with pytest.raises(SpoolRecorderError, match="in flight"):
                    recorder.append(_record("CONCURRENT"))
                with pytest.raises(TimeoutError, match="exclusive spool append did not drain"):
                    recorder.close(timeout=.025)
                assert list(recorder.spool.replay()) == []
                assert not ack.done()
            finally:
                release.set()
            assert len(ack.result(timeout=2.0)) == 8
        assert len(list(recorder.spool.replay())) == 8
        assert recorder.snapshot()["spool_append_batches"] == 1
    finally:
        release.set()
        recorder.close()


@pytest.mark.parametrize("segmented", [False, True])
def test_exclusive_ipc_owner_cancels_before_write_after_reservation_deadline(tmp_path, monkeypatch, segmented):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "exclusive-deadline.spool"), lambda rows: (True,) * len(rows),
        exclusive_append=True, segmented_spool=segmented, append_ack_timeout_seconds=.025,
    )
    original = recorder._reserve_receive_identities
    def delayed(count):
        time.sleep(.06)
        return original(count)

    monkeypatch.setattr(recorder, "_reserve_receive_identities", delayed)
    try:
        with pytest.raises(SpoolRecorderError, match="deadline exceeded before write"):
            recorder.append_records((_record("A"), _record("B")))
        state = recorder.snapshot()
        assert state["failed"]
        assert state["append_ack_timeout_count"] == 1
        assert state["append_cancelled_before_write_count"] == 2
        assert state["spool_appended"] == 0
        assert not list(recorder.spool.replay())
    finally:
        recorder.close()


def test_legacy_exclusive_ipc_owner_late_durable_group_never_gets_ack(tmp_path, monkeypatch):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "exclusive-late.spool"), lambda rows: (True,) * len(rows),
        exclusive_append=True, append_ack_timeout_seconds=.025,
    )
    original = recorder.spool.append_many
    def delayed(rows):
        time.sleep(.06)
        return original(rows)

    monkeypatch.setattr(recorder.spool, "append_many", delayed)
    try:
        with pytest.raises(SpoolRecorderError, match="deadline exceeded"):
            recorder.append_records((_record("A"), _record("B")))
        state = recorder.snapshot()
        assert state["failed"]
        assert state["append_ack_timeout_count"] == 1
        assert state["append_late_durable_count"] == 2
        assert state["append_in_flight"] == 0
        assert len(list(recorder.spool.replay())) == 2
    finally:
        recorder.close()


@pytest.mark.parametrize("previous,current,target,expected", [
    (0, 1, 16, True), (1, 2, 16, False), (15, 16, 16, True),
    (14, 18, 16, True), (16, 17, 16, False), (2, 3, 3, True),
])
def test_append_collector_only_wakes_on_predicate_transition(previous, current, target, expected):
    from app.market_data.shared_index_spool_recorder import _append_collector_needs_wake
    assert _append_collector_needs_wake(previous, current, target) is expected


def test_full_small_append_queue_flushes_without_waiting_for_unreachable_target(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "small-ready.spool"), lambda rows: tuple(True for _ in rows),
        append_batch_wait_seconds=60, max_pending_append_requests=3,
    )
    barrier = Barrier(3)
    def append(index):
        barrier.wait(2)
        return recorder.append(_record(token=f"SMALL-{index}"))
    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(append, index) for index in range(3)]
            assert len({future.result(timeout=3) for future in futures}) == 3
        assert recorder.snapshot()["append_fsync_count"] == 1
        assert len(list(recorder.spool.replay())) == 3
    finally:
        recorder.close()


@pytest.mark.parametrize("segmented",[False,True])
def test_clean_idle_recorder_waits_for_append_not_periodic_spool_scan(tmp_path,monkeypatch,segmented):
    recorder=SharedIndexSpoolRecorder(str(tmp_path/"event-idle.spool"),
        lambda rows:tuple(True for _ in rows),batch_wait_seconds=0,segmented_spool=segmented)
    waiting=Event()
    original_wait=recorder._wake.wait
    wait_timeouts=[]
    def observe(timeout=None):
        wait_timeouts.append(timeout)
        waiting.set()
        return original_wait(timeout)
    monkeypatch.setattr(recorder._wake,"wait",observe)
    try:
        recorder.start()
        assert waiting.wait(2)
        assert all(timeout is None for timeout in wait_timeouts)
        recorder.append(_record(token="WAKE"))
        _wait_until(lambda:recorder.snapshot()["sqlite_committed"]==1)
        assert recorder.snapshot()["recorder_idle_wait_policy"]=="APPEND_EVENT_OR_CHECKPOINT_DEADLINE"
        recorder.close(timeout=2)
        assert recorder._load_checkpoint()>0
    finally:
        recorder.close()


def test_idle_recorder_writer_fault_wakes_and_can_recover(tmp_path,monkeypatch):
    recorder=SharedIndexSpoolRecorder(str(tmp_path/"idle-fault.spool"),
        lambda rows:tuple(True for _ in rows),batch_wait_seconds=0)
    waiting=Event()
    original_wait=recorder._wake.wait
    original_append=recorder.spool.append_many
    def observe(timeout=None):
        waiting.set()
        return original_wait(timeout)
    def fail(_):
        raise OSError("injected append failure")
    monkeypatch.setattr(recorder._wake,"wait",observe)
    try:
        recorder.start()
        assert waiting.wait(2)
        monkeypatch.setattr(recorder.spool,"append_many",fail)
        with pytest.raises(SpoolRecorderError,match="injected append failure"):
            recorder.append(_record())
        _wait_until(lambda:not recorder.snapshot()["running"])
        assert recorder.snapshot()["failed"]
        monkeypatch.setattr(recorder.spool,"append_many",original_append)
        assert recorder.retry_after_failure()
        recorder.append(_record(token="RECOVERED"))
        _wait_until(lambda:recorder.snapshot()["sqlite_committed"]==1)
    finally:
        recorder.close()

def test_legacy_compaction_defers_busy_append_but_not_capacity_pressure(tmp_path, monkeypatch):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "pressure-compact.spool"), lambda rows: tuple(True for _ in rows),
        max_spool_bytes=1000,
    )
    monkeypatch.setattr(recorder, "COMPACTION_THRESHOLD_BYTES", 100)
    extent = [400]
    monkeypatch.setattr(recorder.spool, "published_durable_bytes", lambda: extent[0])
    try:
        assert not recorder._legacy_compaction_due(99)
        assert not recorder._legacy_compaction_due(150)  # less than half committed
        assert recorder._legacy_compaction_due(250)
        with recorder._lock:
            recorder._append_in_flight = 1
        assert not recorder._legacy_compaction_due(250)
        assert recorder._metrics["spool_compaction_pressure_deferrals"] == 1
        extent[0] = 500  # half of configured capacity
        assert recorder._legacy_compaction_due(250)
        extent[0] = 400
        with recorder._lock:
            recorder._append_in_flight = 0
        assert recorder._legacy_compaction_due(250)
    finally:
        with recorder._lock:
            recorder._append_in_flight = 0
        recorder.close()


def test_legacy_compaction_deferral_does_not_change_checkpoint_recovery(tmp_path, monkeypatch):
    path = str(tmp_path / "deferred-compact.spool")
    committed = []
    recorder = SharedIndexSpoolRecorder(
        path, lambda rows: (committed.extend(rows) or tuple(True for _ in rows)),
        batch_wait_seconds=0,
    )
    monkeypatch.setattr(recorder, "COMPACTION_THRESHOLD_BYTES", 1)
    # Deterministically defer optional compaction; the normal checkpoint
    # protocol must still cover the committed frame without rebasing it.
    monkeypatch.setattr(recorder, "_legacy_compaction_due", lambda _offset: False)
    try:
        recorder.append(_record(token="DEFERRED-COMPACT"))
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        assert recorder.snapshot()["spool_compactions"] == 0
        assert recorder._load_checkpoint() > 0
    finally:
        recorder.close()
    replayed = []
    reopened = SharedIndexSpoolRecorder(
        path, lambda rows: (replayed.extend(rows) or tuple(True for _ in rows)),
        batch_wait_seconds=0,
    )
    try:
        reopened.start()
        reopened.close()
        assert len(committed) == 1
        assert not replayed
    finally:
        reopened.close()



def test_default_append_collection_tuning_preserves_explicit_override_and_hard_group_bounds(tmp_path):
    from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder
    commit = lambda rows: tuple(True for _ in rows)
    default = SharedIndexSpoolRecorder(str(tmp_path/"default.spool"),commit)
    explicit = SharedIndexSpoolRecorder(str(tmp_path/"explicit.spool"),commit,
                                       append_batch_wait_seconds=0.001)
    try:
        assert default.snapshot()["append_batch_wait_seconds"] == 0.002
        assert explicit.snapshot()["append_batch_wait_seconds"] == 0.001
        assert default.snapshot()["append_ready_group_size"] == 16
        assert default._append_ready_target == explicit._append_ready_target == 16
        assert default._append_ack_timeout_seconds == explicit._append_ack_timeout_seconds
        with pytest.raises(ValueError,match="1..64"):
            default.append_records((None,)*65)
    finally:
        default.close()
        explicit.close()


@pytest.mark.parametrize("segmented", [False, True])
def test_unchanged_durable_tail_skips_redundant_commit_read(tmp_path, monkeypatch, segmented):
    committed = []
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "empty-tail.spool"),
        lambda rows: committed.extend(row["record"].symbol for row in rows) or tuple(True for _ in rows),
        batch_size=8, batch_wait_seconds=.001, segmented_spool=segmented,
    )
    original = recorder._read_batch
    suffix_reads = []
    def tracked(**kwargs):
        if kwargs.get("after_offset") is not None:
            suffix_reads.append(kwargs["after_offset"])
        return original(**kwargs)
    monkeypatch.setattr(recorder, "_read_batch", tracked)
    # Test tail-read behavior, not the independent wall-clock ingress age
    # policy (a busy CI host can legitimately consume the optional wait).
    monkeypatch.setattr(recorder, "_limit_collection_by_ingress_age", lambda frames, wait: wait)
    try:
        recorder.append(_record(token="FIRST"))
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        assert recorder.snapshot()["commit_empty_tail_read_skips"] == 1
        assert suffix_reads == []
        recorder.append(_record(token="SECOND"))
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 2)
        assert committed == ["FIRST", "SECOND"]
        assert recorder.snapshot()["commit_empty_tail_read_skips"] == 2
    finally:
        recorder.close()


@pytest.mark.parametrize("segmented", [False, True])
def test_append_after_empty_tail_check_is_drained_next_pass(tmp_path, monkeypatch, segmented):
    committed = []
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "tail-race.spool"),
        lambda rows: committed.extend(row["record"].symbol for row in rows) or tuple(True for _ in rows),
        batch_size=8, batch_wait_seconds=.001, segmented_spool=segmented,
    )
    original = recorder.spool.at_verified_durable_end
    inserted = False
    def race(offset):
        nonlocal inserted
        same = original(offset)
        if same and not inserted:
            inserted = True
            recorder.append(_record(token="AFTER-CHECK"))
        return same
    monkeypatch.setattr(recorder.spool, "at_verified_durable_end", race)
    # Test tail-read behavior, not the independent wall-clock ingress age
    # policy (a busy CI host can legitimately consume the optional wait).
    monkeypatch.setattr(recorder, "_limit_collection_by_ingress_age", lambda frames, wait: wait)
    try:
        recorder.append(_record(token="FIRST"))
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 2)
        assert committed == ["FIRST", "AFTER-CHECK"]
        assert recorder.snapshot()["commit_empty_tail_read_skips"] >= 1
    finally:
        recorder.close()

@pytest.mark.parametrize("pressure", ["pending", "in_flight", "flushing", "recent_durable"])
def test_time_checkpoint_yields_to_append_only_within_bounded_window(monkeypatch, pressure):
    from threading import RLock
    import app.market_data.shared_index_spool_recorder as module
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._lock = RLock()
    recorder._stop = Event()
    recorder._cursor = 123
    recorder._checkpoint_dirty_since = 10.0
    recorder._checkpoint_interval_seconds = .25
    recorder._checkpoint_dirty_frames = 1
    recorder._checkpoint_max_frames = 512
    recorder._append_pending = [object()] if pressure == "pending" else []
    recorder._append_in_flight = int(pressure == "in_flight")
    recorder._append_flushing = pressure == "flushing"
    recorder._last_durable_append_at = 10.249 if pressure == "recent_durable" else None
    recorder._metrics = {"checkpoint_append_pressure_deferrals": 0}
    persisted = []
    monkeypatch.setattr(recorder, "_persist_checkpoint", persisted.append)
    clock = [10.25]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    recorder._flush_checkpoint_if_due()
    assert persisted == []
    assert recorder._metrics["checkpoint_append_pressure_deferrals"] == 1
    assert recorder._idle_checkpoint_timeout() == pytest.approx(.025)

    # Persistent pressure cannot move the absolute deadline.
    clock[0] = 10.276
    if pressure == "recent_durable":
        recorder._last_durable_append_at = 10.275
    recorder._flush_checkpoint_if_due()
    assert persisted == [123]

    # Force and frame-bound recovery are never delayed by live append.
    clock[0] = 10.251
    recorder._flush_checkpoint_if_due(force=True)
    recorder._checkpoint_dirty_frames = 512
    recorder._flush_checkpoint_if_due()
    assert persisted == [123, 123, 123]

    # Default immediate checkpoints remain immediate.
    recorder._checkpoint_dirty_frames = 1
    recorder._checkpoint_interval_seconds = 0
    recorder._flush_checkpoint_if_due()
    assert persisted == [123, 123, 123, 123]

    # A clean dirty watermark is due at the original cadence.
    recorder._checkpoint_interval_seconds = .25
    recorder._append_pending = []
    recorder._append_in_flight = 0
    recorder._append_flushing = False
    recorder._last_durable_append_at = None
    recorder._flush_checkpoint_if_due()
    assert persisted == [123, 123, 123, 123, 123]

def test_embedded_append_pressure_window_is_bounded_and_recovers():
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._append_batch_wait_seconds = .002
    recorder._append_pressure_active = False
    recorder._append_pressure_fast_groups = 0
    recorder._last_storage_pressure_at = None
    assert recorder._effective_append_wait_locked() == .002
    recorder._observe_append_pressure_locked(5_000_000)
    assert recorder._effective_append_wait_locked() == .008
    for _ in range(3):
        recorder._observe_append_pressure_locked(1_000_000)
    assert recorder._effective_append_wait_locked() == .008
    recorder._observe_append_pressure_locked(3_000_000)
    for _ in range(3):
        recorder._observe_append_pressure_locked(500_000)
    assert recorder._effective_append_wait_locked() == .008
    recorder._observe_append_pressure_locked(500_000)
    assert recorder._effective_append_wait_locked() == .002


@pytest.mark.parametrize("wait", [0, .001, .01])
def test_explicit_nondefault_append_window_is_not_adapted(wait):
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._append_batch_wait_seconds = wait
    recorder._append_pressure_active = False
    recorder._append_pressure_fast_groups = 0
    recorder._observe_append_pressure_locked(400_000_000)
    assert recorder._effective_append_wait_locked() == wait


def test_exclusive_legacy_compaction_defers_until_pressure_or_shutdown(tmp_path, monkeypatch):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "exclusive-legacy-pressure.spool"),
        lambda rows: tuple(True for _ in rows),
        max_spool_bytes=1000, exclusive_append=True,
    )
    monkeypatch.setattr(recorder, "COMPACTION_THRESHOLD_BYTES", 100)
    extent = [400]
    monkeypatch.setattr(recorder.spool, "published_durable_bytes", lambda: extent[0])
    try:
        # Local child looks idle, but the parent may have queued commands.
        assert not recorder._legacy_compaction_due(250)
        assert recorder._metrics["spool_compaction_pressure_deferrals"] == 1
        extent[0] = 500
        assert recorder._legacy_compaction_due(250)
        assert not recorder._legacy_compaction_due(200)  # insufficient committed prefix
        extent[0] = 400
        recorder._stop.set()
        assert recorder._legacy_compaction_due(250)
    finally:
        recorder.close()


def test_exclusive_legacy_deferral_preserves_checkpoint_across_restart(tmp_path, monkeypatch):
    path = str(tmp_path / "exclusive-legacy-restart.spool")
    committed = []
    recorder = SharedIndexSpoolRecorder(
        path, lambda rows: (committed.extend(rows) or tuple(True for _ in rows)),
        batch_wait_seconds=0, exclusive_append=True,
    )
    monkeypatch.setattr(recorder, "COMPACTION_THRESHOLD_BYTES", 1)
    try:
        recorder.append(_record(token="EXCLUSIVE-KEEP"))
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        assert recorder.snapshot()["spool_compactions"] == 0
        assert recorder.snapshot()["spool_compaction_pressure_deferrals"] >= 1
        assert recorder._load_checkpoint() > 0
    finally:
        recorder.close()
    replayed = []
    reopened = SharedIndexSpoolRecorder(
        path, lambda rows: (replayed.extend(rows) or tuple(True for _ in rows)),
        batch_wait_seconds=0, exclusive_append=True,
    )
    try:
        reopened.start()
        reopened.close()
        assert len(committed) == 1
        assert replayed == []
    finally:
        reopened.close()


def test_background_collection_adapts_only_during_recent_ingress(monkeypatch):
    import app.market_data.shared_index_spool_recorder as module
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._batch_size = recorder.DEFAULT_COMMIT_BATCH_SIZE
    recorder._batch_wait_seconds = recorder.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
    recorder._append_pending = []
    recorder._append_in_flight = 0
    recorder._append_flushing = False
    recorder._last_durable_append_at = None
    recorder._checkpoint_interval_seconds = .25
    recorder._checkpoint_dirty_since = None
    recorder._checkpoint_dirty_frames = 0
    recorder._checkpoint_max_frames = 512
    recorder._last_storage_pressure_at = None
    clock = [20.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    assert recorder._effective_commit_wait_locked() == .012
    recorder._last_durable_append_at = 19.99
    assert recorder._effective_commit_wait_locked() == .024
    clock[0] = 20.02
    assert recorder._effective_commit_wait_locked() == .012
    recorder._append_in_flight = 1
    assert recorder._effective_commit_wait_locked() == .024
    for configured in (0, .001, .05):
        recorder._batch_wait_seconds = configured
        assert recorder._effective_commit_wait_locked() == configured
    recorder._batch_wait_seconds = .012
    recorder._batch_size = 8
    assert recorder._effective_commit_wait_locked() == .012


@pytest.mark.parametrize("segmented", [False, True])
def test_backlog_batches_reduce_full_sync_transactions_without_checkpoint_overrun(tmp_path, segmented):
    committed = []
    sizes = []
    confirmed_offsets = []
    def commit(rows):
        sizes.append(len(rows))
        committed.extend(row["record"].provider_sequence_number for row in rows)
        return (True,) * len(rows)
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "backlog.spool"), commit,
        checkpoint_interval_seconds=1, checkpoint_max_frames=512,
        batch_wait_seconds=0, segmented_spool=segmented,
        append_batch_wait_seconds=0,
    )
    original_checkpoint = recorder._persist_checkpoint
    def checkpoint(offset):
        confirmed_offsets.append((offset, len(committed)))
        original_checkpoint(offset)
    recorder._persist_checkpoint = checkpoint
    try:
        stamp = time.time_ns()
        for start in range(1, 601, 64):
            recorder.append_records(tuple(_record(timestamp_ns=stamp+i, provider_sequence_number=i)
                                          for i in range(start, min(start+64, 601))))
        assert committed == []
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 600, timeout=5)
        assert committed == list(range(1, 601))
        assert sizes == [128, 256, 128, 88]
        assert confirmed_offsets[0][1] == 512
        snap = recorder.snapshot()
        assert snap["commit_backlog_expanded_batches"] == 1
        assert snap["commit_backlog_extra_frames"] == 128
    finally:
        recorder.close()
    assert confirmed_offsets[-1][1] == 600


def test_backlog_limit_preserves_custom_size_and_checkpoint_bounds():
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._batch_size = 128
    recorder._batch_wait_seconds = .012
    recorder._last_storage_pressure_at = None
    recorder._checkpoint_interval_seconds = .25
    recorder._checkpoint_max_frames = 512
    recorder._checkpoint_dirty_frames = 320
    recorder._previous_commit_full = True
    assert recorder._effective_commit_limit_locked() == 192
    recorder._checkpoint_dirty_frames = 480
    assert recorder._effective_commit_limit_locked() == 32
    recorder._previous_commit_full = False
    assert recorder._effective_commit_limit_locked() == 32
    recorder._checkpoint_dirty_frames = 0
    assert recorder._effective_commit_limit_locked() == 128
    recorder._previous_commit_full = True
    recorder._batch_size = 64
    assert recorder._effective_commit_limit_locked() == 64
    recorder._batch_size = 128
    recorder._checkpoint_interval_seconds = 0
    assert recorder._effective_commit_limit_locked() == 128


@pytest.mark.parametrize("exclusive", [False, True])
def test_recent_slow_io_expands_first_ready_prefix_without_extra_collection(tmp_path, monkeypatch, exclusive):
    """An actual prior full batch is not necessary once I/O pressure is known."""
    import app.market_data.shared_index_spool_recorder as module
    committed, sizes, confirmed = [], [], []
    def commit(rows):
        sizes.append(len(rows))
        committed.extend(row["record"].provider_sequence_number for row in rows)
        return (True,) * len(rows)
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "pressure.spool"), commit, checkpoint_interval_seconds=.25,
        checkpoint_max_frames=512, exclusive_append=exclusive,
        append_batch_wait_seconds=0,
    )
    clock = [100.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    original_checkpoint = recorder._persist_checkpoint
    def checkpoint(offset):
        confirmed.append(len(committed))
        original_checkpoint(offset)
    recorder._persist_checkpoint = checkpoint
    try:
        stamp = time.time_ns()
        for start in range(1, 601, 64):
            recorder.append_records(tuple(_record(timestamp_ns=stamp+i, provider_sequence_number=i)
                                          for i in range(start, min(start+64, 601))))
        # Supply a controlled observed append duration. All frames above
        # already crossed real fsync; this changes only the background policy.
        with recorder._lock:
            recorder._observe_storage_pressure_locked(100_000_000, phase="append")
            assert recorder._previous_commit_full is False
            assert recorder._effective_commit_limit_locked() == 512
            assert recorder._effective_commit_wait_locked() <= .024
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 600, timeout=5)
        assert committed == list(range(1, 601))
        assert sizes == [512, 88]
        assert confirmed[0] == 512
        snapshot = recorder.snapshot()
        assert snapshot["commit_storage_pressure_expanded_batches"] == 1
        assert snapshot["commit_storage_pressure_extra_frames"] == 384
        assert snapshot["storage_pressure_slow_append_count"] >= 1
    finally:
        recorder.close()
    assert confirmed[-1] == 600


def test_storage_pressure_window_expires_and_custom_policy_and_frame_bound_hold(monkeypatch):
    import app.market_data.shared_index_spool_recorder as module
    clock = [20.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._batch_size = 128
    recorder._batch_wait_seconds = .012
    recorder._checkpoint_interval_seconds = .25
    recorder._checkpoint_max_frames = 512
    recorder._checkpoint_dirty_frames = 0
    recorder._previous_commit_full = False
    recorder._last_storage_pressure_at = None
    recorder._metrics = {"storage_pressure_slow_append_count": 0, "storage_pressure_slow_commit_count": 0}
    assert recorder._effective_commit_limit_locked() == 128
    recorder._observe_storage_pressure_locked(30_000_000, phase="commit")
    assert recorder._effective_commit_limit_locked() == 512
    assert recorder._metrics["storage_pressure_slow_commit_count"] == 1
    # A slow production disk may finish a bounded full transaction across
    # the recovery trigger instead of writing a tiny partial transaction.
    # The checkpoint is forced immediately after that transaction.
    recorder._checkpoint_dirty_frames = 100
    assert recorder._effective_commit_limit_locked() == 512
    recorder._checkpoint_dirty_frames = 480
    assert recorder._effective_commit_limit_locked() == 512
    recorder._checkpoint_dirty_frames = 512
    assert recorder._effective_commit_limit_locked() == 1
    recorder._checkpoint_dirty_frames = 0
    recorder._batch_wait_seconds = 0
    assert recorder._effective_commit_limit_locked() == 128
    recorder._batch_wait_seconds = .012
    clock[0] += .251
    assert recorder._effective_commit_limit_locked() == 128


def test_slow_checkpoint_drains_newly_durable_suffix_in_existing_wait(tmp_path, monkeypatch):
    """Real checkpoint and append fsyncs; simulated elapsed checkpoint time."""
    import app.market_data.shared_index_spool_recorder as module

    entered, release = Event(), Event()
    sizes, committed = [], []

    def commit(rows):
        sizes.append(len(rows))
        committed.extend(row["record"].provider_sequence_number for row in rows)
        return (True,) * len(rows)

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "checkpoint-pressure.spool"), commit,
        checkpoint_interval_seconds=.25, exclusive_append=True,
        append_batch_wait_seconds=0,
    )
    original_wait = recorder._stop.wait
    waits = []

    def collection_wait(seconds):
        waits.append(seconds)
        entered.set()
        assert release.wait(5)
        return original_wait(0)

    monkeypatch.setattr(recorder._stop, "wait", collection_wait)
    monkeypatch.setattr(module, "monotonic", lambda: 100.)
    try:
        # Exercise the real checkpoint writer; inject wall-clock evidence
        # only in this call, before the recorder thread is active.
        clock_ns = iter((100_000_000, 150_000_000))
        with monkeypatch.context() as patch:
            patch.setattr(module, "monotonic_ns", lambda: next(clock_ns))
            recorder._persist_checkpoint(0)
        assert recorder._load_checkpoint() == 0
        assert recorder.snapshot()["storage_pressure_slow_checkpoint_count"] == 1
        stamp = time.time_ns()
        recorder.append_records(tuple(_record(timestamp_ns=stamp+i, provider_sequence_number=i)
                                      for i in range(1, 9)))
        recorder.start()
        assert entered.wait(5)
        for start in range(9, 209, 64):
            recorder.append_records(tuple(_record(timestamp_ns=stamp+i, provider_sequence_number=i)
                                          for i in range(start, min(start+64, 209))))
        # All 208 records have crossed actual fsync; no SQLite commit yet.
        assert recorder.snapshot()["spool_appended"] == 208
        assert not committed
        release.set()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 208, timeout=5)
        assert sizes == [208]
        assert committed == list(range(1, 209))
        assert len(waits) == 1 and waits[0] <= .024
        assert recorder.snapshot()["commit_storage_pressure_extra_frames"] == 80
    finally:
        release.set()
        recorder.close()


def test_default_receive_id_block_refills_only_after_bounded_4096_ids(tmp_path):
    """A full-size reservation amortizes ledger fsync without ID reuse."""
    from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator

    ledger = SQLiteArrivalSequenceCoordinator(tmp_path / "ledger.sqlite3")
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "receive-ids.spool"), lambda rows: (True,) * len(rows),
        identity_coordinator=ledger, minimum_receive_identity_ns=100,
        exclusive_append=True, append_batch_wait_seconds=0,
    )
    try:
        records = tuple(_record(token=f"LEASE-{i}") for i in range(64))
        for _ in range(64):
            recorder.append_records(records)
        assert recorder.snapshot()["identity_reservation_count"] == 1
        assert recorder.snapshot()["receive_identity_cache_remaining"] == 0
        assert ledger.latest_reserved_sequence(source="shared-index-receive-identity", timeframe="tick") == 4196
        recorder.append_records(records)
        assert recorder.snapshot()["identity_reservation_count"] == 2
        ids = [payload["receive_identity_ns"] for _, payload in recorder.spool.replay()]
        assert ids == list(range(101, 4261))
        assert ledger.latest_reserved_sequence(source="shared-index-receive-identity", timeframe="tick") == 8292
    finally:
        recorder.close()
        ledger.close()


def test_pressure_commit_collection_never_extends_checkpoint_or_custom_policy(monkeypatch):
    import app.market_data.shared_index_spool_recorder as module

    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._batch_size = recorder.DEFAULT_COMMIT_BATCH_SIZE
    recorder._batch_wait_seconds = recorder.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
    recorder._append_pending = []
    recorder._append_in_flight = 1
    recorder._append_flushing = False
    recorder._last_durable_append_at = None
    recorder._last_storage_pressure_at = 20.
    recorder._checkpoint_interval_seconds = .25
    recorder._checkpoint_max_frames = 512
    recorder._checkpoint_dirty_frames = 0
    recorder._checkpoint_dirty_since = None
    clock = [20.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    # Never delay the first committed prefix just because an append was slow.
    assert recorder._effective_commit_wait_locked() == .024
    recorder._checkpoint_dirty_frames = 100
    recorder._checkpoint_dirty_since = 20.
    assert recorder._effective_commit_wait_locked() == .048
    clock[0] = 20.24
    assert recorder._effective_commit_wait_locked() == pytest.approx(.01)
    clock[0] = 20.25
    assert recorder._effective_commit_wait_locked() == 0
    recorder._checkpoint_dirty_frames = 512
    assert recorder._effective_commit_wait_locked() == 0
    recorder._checkpoint_dirty_frames = 100
    recorder._checkpoint_dirty_since = 20.3
    clock[0] = 20.3
    assert recorder._effective_commit_wait_locked() == .024  # pressure expired
    recorder._last_storage_pressure_at = 20.3
    recorder._batch_wait_seconds = .003
    assert recorder._effective_commit_wait_locked() == .003
    recorder._batch_wait_seconds = .012
    recorder._checkpoint_interval_seconds = 0
    assert recorder._effective_commit_wait_locked() == .024


def test_embedded_group_pressure_survives_fast_append_while_sqlite_stalled(monkeypatch):
    import app.market_data.shared_index_spool_recorder as module
    clock = [100.]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._append_batch_wait_seconds = .002
    recorder._append_pressure_active = False
    recorder._append_pressure_fast_groups = 0
    recorder._last_storage_pressure_at = None
    recorder._append_ready_target = 16
    recorder._append_queue_capacity = 64
    recorder._metrics = {"storage_pressure_slow_commit_count": 0}
    assert recorder._effective_append_wait_locked() == .002
    assert recorder._effective_append_target_locked(False) == 16
    recorder._observe_storage_pressure_locked(440_000_000, phase="commit")
    recorder._observe_append_pressure_locked(5_000_000)
    for _ in range(4):
        recorder._observe_append_pressure_locked(500_000)
    assert not recorder._append_pressure_active
    assert recorder._embedded_collection_pressured_locked()
    assert recorder._effective_append_wait_locked() == .008
    assert recorder._effective_append_target_locked(True) == 36
    recorder._append_queue_capacity = 18
    assert recorder._effective_append_target_locked(True) == 18
    clock[0] += .251
    assert not recorder._embedded_collection_pressured_locked()
    assert recorder._effective_append_wait_locked() == .002
    assert recorder._effective_append_target_locked(False) == 16
    recorder._append_batch_wait_seconds = .001
    recorder._observe_storage_pressure_locked(440_000_000, phase="commit")
    assert not recorder._embedded_collection_pressured_locked()
    assert recorder._effective_append_wait_locked() == .001


@pytest.mark.parametrize("segmented", [True, False])
def test_full_pressured_backlog_commits_one_ready_checkpoint_prefix(tmp_path, segmented, monkeypatch):
    import app.market_data.shared_index_spool_recorder as module
    committed, checkpoints, sizes = [], [], []
    def commit(rows):
        sizes.append(len(rows))
        committed.extend(row["record"].provider_sequence_number for row in rows)
        return (True,) * len(rows)
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "pressure-prefix.spool"), commit, checkpoint_interval_seconds=.25,
        segmented_spool=segmented, append_batch_wait_seconds=0)
    persist = recorder._persist_checkpoint
    def checkpoint(offset):
        persist(offset)
        checkpoints.append(len(committed))
    monkeypatch.setattr(recorder, "_persist_checkpoint", checkpoint)
    monkeypatch.setattr(module, "monotonic", lambda: 100.)
    try:
        stamp = time.time_ns()
        for start in range(1, 1025, 64):
            recorder.append_records(tuple(_record(timestamp_ns=stamp+i, provider_sequence_number=i)
                                          for i in range(start, start+64)))
        with recorder._lock:
            recorder._observe_storage_pressure_locked(100_000_000, phase="commit")
        recorder.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1024, timeout=5)
        assert sizes == [512, 512]
        assert checkpoints == [512, 1024]
        assert committed == list(range(1, 1025))
    finally:
        recorder.close()


@pytest.mark.parametrize("segmented", [False, True])
def test_pressure_drains_full_transaction_across_recovery_trigger(tmp_path, monkeypatch, segmented):
    """Real durable frames and checkpoint; pressure never creates a tiny SQL tail."""
    import app.market_data.shared_index_spool_recorder as module
    entered, release = Event(), Event()
    sizes, committed, checkpoints = [], [], []
    path = str(tmp_path / "cross-trigger.spool")
    def commit(rows):
        sizes.append(len(rows))
        if len(sizes) == 1:
            entered.set()
            assert release.wait(5)
        committed.extend(row["record"].provider_sequence_number for row in rows)
        return (True,) * len(rows)
    recorder = SharedIndexSpoolRecorder(
        path, commit, checkpoint_interval_seconds=.25,
        segmented_spool=segmented, append_batch_wait_seconds=0)
    original_checkpoint = recorder._persist_checkpoint
    def checkpoint(offset):
        original_checkpoint(offset)
        checkpoints.append(len(committed))
    monkeypatch.setattr(recorder, "_persist_checkpoint", checkpoint)
    monkeypatch.setattr(module, "monotonic", lambda: 100.)
    try:
        stamp = time.time_ns()
        def append(start, end):
            for first in range(start, end, 64):
                recorder.append_records(tuple(
                    _record(timestamp_ns=stamp+i, provider_sequence_number=i)
                    for i in range(first, min(first+64, end))))
        append(1, 101)
        recorder.start()
        assert entered.wait(5)
        append(101, 613)
        with recorder._lock:
            recorder._observe_storage_pressure_locked(100_000_000, phase="append")
        release.set()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 612, timeout=5)
        assert sizes == [100, 512]
        assert checkpoints == [612]
        assert committed == list(range(1, 613))
    finally:
        release.set()
        recorder.close()
    replayed = []
    reopened = SharedIndexSpoolRecorder(
        path, lambda rows: replayed.extend(rows) or (True,) * len(rows),
        segmented_spool=segmented, batch_wait_seconds=0)
    try:
        reopened.start()
    finally:
        reopened.close()
    assert replayed == []


def test_standby_reservation_allows_cached_ids_and_preserves_disjoint_ranges(tmp_path, monkeypatch):
    from threading import Thread, Event
    from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
    ledger = SQLiteArrivalSequenceCoordinator(tmp_path / "ids.sqlite3")
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "ids.spool"), lambda rows: (True,) * len(rows),
        identity_coordinator=ledger, minimum_receive_identity_ns=100,
        checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
    )
    entered, release = Event(), Event()
    reserve = ledger.reserve_range

    def blocked(**kwargs):
        entered.set()
        assert release.wait(3)
        return reserve(**kwargs)

    worker = Thread(target=recorder._prefetch_receive_block)
    try:
        assert recorder._reserve_receive_identities(3072)[-1] == 3172
        monkeypatch.setattr(ledger, "reserve_range", blocked)
        worker.start()
        assert entered.wait(2)
        assert recorder._reserve_receive_identities(1024)[-1] == 4196
        release.set()
        worker.join(2)
        assert recorder.snapshot()["receive_identity_standby_ids"] == 4096
        recorder._prefetch_receive_block()
        assert recorder._reserve_receive_identities(2) == (4197, 4198)
        assert recorder.snapshot()["identity_reservation_count"] == 2
        assert recorder.snapshot()["receive_identity_standby_ids"] == 0
    finally:
        release.set()
        if worker.ident is not None:
            worker.join(4)
        recorder.close()
        ledger.close()


@pytest.mark.parametrize("segmented", [False, True])
def test_historical_materialization_reports_every_frame_after_independent_ingress(tmp_path, monkeypatch, segmented):
    """Use real spool fsync and FULL-sync SQLite while materialization is paused."""
    import sqlite3
    import app.market_data.shared_index_spool_recorder as module

    entered, release = Event(), Event()
    connection = sqlite3.connect(tmp_path / "materialized.sqlite3", check_same_thread=False)
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=FULL")
    connection.execute("CREATE TABLE observations (seq INTEGER PRIMARY KEY)")
    connection.commit()

    def commit(rows):
        entered.set()
        assert release.wait(5)
        connection.executemany("INSERT INTO observations VALUES (?)",
                               [(row["record"].provider_sequence_number,) for row in rows])
        connection.commit()
        return (True,) * len(rows)

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "materialization.spool"), commit, batch_wait_seconds=0,
        append_batch_wait_seconds=0, segmented_spool=segmented,
    )
    try:
        recorder.start()
        records = [_record(provider_sequence_number=i) for i in range(1, 11)]
        recorder.append(records[0])
        assert entered.wait(2)
        for record in records[1:]:
            recorder.append(record)
        snap = recorder.snapshot()
        assert snap["spool_appended"] == 10
        assert snap["sqlite_committed"] == snap["historical_materialization_count"] == 0
        # Simulate elapsed wall age without relying on a slow CI disk.
        commit_wall = max(record.received_at_wall_ns for record in records) + 600_000_000
        monkeypatch.setattr(module, "time_ns", lambda: commit_wall)
        release.set()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 10, timeout=5)
        snap = recorder.snapshot()
        assert snap["historical_materialization_count"] == 10
        assert snap["historical_materialization_ingress_timestamp_count"] == 10
        assert snap["historical_materialization_clock_invalid_count"] == 0
        assert snap["historical_materialization_over_budget_count"] == 10
        assert connection.execute("SELECT seq FROM observations ORDER BY seq").fetchall() == [(i,) for i in range(1, 11)]
    finally:
        release.set()
        try:
            recorder.close(timeout=5)
        finally:
            connection.close()


def test_ingress_age_bounds_collection_even_when_spool_receipt_is_recent(monkeypatch):
    import app.market_data.shared_index_spool_recorder as module

    now = 1_800_000_000_000_000_000
    monkeypatch.setattr(module, "time_ns", lambda: now)
    # The first frame is newer, because per-key dispatch need not preserve
    # wall time across lanes. The second has already spent 240ms in ingress.
    frames = [(0, 1, {"record": {"received_at_wall_ns": now - 10_000_000},
                       "received_at_ns": now}),
              (1, 2, {"record": {"received_at_wall_ns": now - 240_000_000},
                       "received_at_ns": now})]
    recorder = object.__new__(SharedIndexSpoolRecorder)
    assert recorder._limit_collection_by_ingress_age(frames, .048) == .01
    frames[1][2]["record"]["received_at_wall_ns"] = now - 300_000_000
    assert recorder._limit_collection_by_ingress_age(frames, .048) == 0.
    frames[1][2]["record"]["received_at_wall_ns"] = None
    frames[1][2]["received_at_ns"] = now - 249_000_000
    assert recorder._limit_collection_by_ingress_age(frames, .048) == .001
    frames[1][2]["record"]["received_at_wall_ns"] = now + 1
    assert recorder._limit_collection_by_ingress_age(frames, .048) == 0.


def test_recent_historical_stall_removes_optional_collection_headroom(monkeypatch):
    import app.market_data.shared_index_spool_recorder as module

    now = 1_800_000_000_000_000_000
    clock = [10.]
    monkeypatch.setattr(module, "time_ns", lambda: now)
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._metrics = {"storage_pressure_slow_commit_count": 0}
    frames = [(0, 1, {"record": {"received_at_wall_ns": now - 120_000_000},
                       "received_at_ns": now})]
    assert recorder._limit_collection_by_ingress_age(frames, .048) == .048
    recorder._observe_storage_pressure_locked(400_000_000, phase="commit")
    assert recorder._limit_collection_by_ingress_age(frames, .048) == 0.
    clock[0] += .1
    recorder._observe_storage_pressure_locked(30_000_000, phase="commit")
    assert recorder._limit_collection_by_ingress_age(frames, .048) == 0.
    clock[0] += .151
    assert recorder._limit_collection_by_ingress_age(frames, .048) == .048
    assert recorder.HISTORICAL_MATERIALIZATION_BUDGET_NS == 500_000_000


def test_wal_maintenance_does_not_block_durable_admission_or_sql_commit(tmp_path, monkeypatch):
    """Real journal and spool; a stalled maintenance worker cannot stall either lane."""
    import sqlite3
    from threading import Event

    journal = SharedIndexObservationJournal(
        str(tmp_path / "market.sqlite3"), spool_path=str(tmp_path / "market.spool"),
        spool_checkpoint_interval_seconds=.25, external_replay_enabled=True,
    )
    recorder = journal._spool_recorder
    entered, release = Event(), Event()
    original = recorder._wal_checkpoint
    monkeypatch.setattr(recorder, "WAL_CHECKPOINT_THRESHOLD_FRAMES", 1)
    monkeypatch.setattr(recorder, "WAL_CHECKPOINT_MAX_DEFER_FRAMES", 1)
    def blocked():
        entered.set()
        assert release.wait(5)
        return original()
    monkeypatch.setattr(recorder, "_wal_checkpoint", blocked)
    journal.start()
    try:
        assert journal.admit(_record("1", provider_sequence_number=1))
        assert entered.wait(3)
        # Checkpoint worker is deliberately parked while 10 more ticks are
        # fsynced and FULL-sync SQLite-materialized on the original writer.
        for i in range(2, 12):
            assert journal.admit(_record(str(i), provider_sequence_number=i))
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 11, timeout=3)
        assert recorder.snapshot()["wal_checkpoint_inflight"]
        assert recorder.snapshot()["wal_checkpoint_observation_debt"] == 11
        shard = next(tmp_path.glob("market_????_??_??.sqlite3"))
        with sqlite3.connect(shard.as_uri() + "?mode=ro", uri=True) as reader:
            assert reader.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0] == 11
        writer = journal.repository.catalog._catalogs[shard]._db
        assert writer.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 0
        assert writer.execute("PRAGMA synchronous").fetchone()[0] == 2
        # The maintenance job must not acquire the serialized journal writer
        # lock -- doing so would deadlock here until this assertion times out.
        with journal._serialized_repository._lock:
            release.set()
            _wait_until(lambda: recorder.snapshot()["wal_checkpoint_count"] >= 1, timeout=3)
        _wait_until(lambda: recorder.snapshot()["wal_checkpoint_observation_debt"] == 0, timeout=3)
        assert recorder.snapshot()["wal_checkpoint_error_count"] == 0
        assert recorder.snapshot()["historical_materialization_count"] == 11
    finally:
        release.set()
        journal.close()
    # Durable restart still reads exactly the accepted observations.
    reopened = SharedIndexObservationJournal(
        str(tmp_path / "market.sqlite3"), spool_path=str(tmp_path / "market.spool"),
        spool_checkpoint_interval_seconds=.25, external_replay_enabled=True,
    )
    try:
        assert reopened.repository.catalog.read_source_summary(
            tmp_path / "market.sqlite3", source="shared-index-runner", timeframe="tick",
        )["record_count"] == 11
    finally:
        reopened.close()


def test_wal_partial_checkpoint_preserves_debt_and_retries(tmp_path, monkeypatch):
    """Pinned readers cannot be treated as a completed WAL checkpoint."""
    from threading import Event

    partial_seen, finish = Event(), Event()
    calls = []
    def checkpoint():
        calls.append(1)
        if len(calls) == 1:
            partial_seen.set()
            return (0, 6, 2)
        assert finish.wait(5)
        return (0, 6, 6)

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "wal.spool"), lambda rows: (True,) * len(rows),
        checkpoint_interval_seconds=.25, wal_checkpoint=checkpoint,
        append_batch_wait_seconds=0,
    )
    monkeypatch.setattr(recorder, "WAL_CHECKPOINT_THRESHOLD_FRAMES", 1)
    monkeypatch.setattr(recorder, "WAL_CHECKPOINT_MAX_DEFER_FRAMES", 1)
    try:
        recorder.start()
        recorder.append(_record(provider_sequence_number=1))
        assert partial_seen.wait(3)
        _wait_until(lambda: recorder.snapshot()["wal_checkpoint_partial_count"] == 1)
        assert recorder.snapshot()["wal_checkpoint_observation_debt"] == 1
        # Idle retry is timed even with no further market ticks.
        _wait_until(lambda: len(calls) == 2, timeout=3)
        finish.set()
        _wait_until(lambda: recorder.snapshot()["wal_checkpoint_observation_debt"] == 0)
        assert recorder.snapshot()["wal_checkpoint_error_count"] == 0
    finally:
        finish.set()
        recorder.close()


def test_real_passive_wal_checkpoint_reports_pinned_reader_without_losing_ticks(tmp_path):
    import sqlite3

    journal = SharedIndexObservationJournal(
        str(tmp_path / "market.sqlite3"), spool_path=str(tmp_path / "market.spool"),
        spool_checkpoint_interval_seconds=.25, external_replay_enabled=True,
    )
    recorder = journal._spool_recorder
    journal.start()
    try:
        assert journal.admit(_record("1", provider_sequence_number=1))
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        shard = next(tmp_path.glob("market_????_??_??.sqlite3"))
        reader = sqlite3.connect(shard.as_uri() + "?mode=ro", uri=True)
        try:
            reader.execute("BEGIN")
            assert reader.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0] == 1
            for i in range(2, 7):
                assert journal.admit(_record(str(i), provider_sequence_number=i))
            _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 6)
            busy, frames, completed = journal.repository.catalog.checkpoint_live_wal_passive()
            assert busy or completed < frames
            # The pinned read snapshot cannot be advanced or invalidated by
            # maintenance. The committed current snapshot retains all rows.
            assert reader.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0] == 1
        finally:
            reader.close()
        busy, frames, completed = journal.repository.catalog.checkpoint_live_wal_passive()
        assert not busy and completed == frames
        with sqlite3.connect(shard.as_uri() + "?mode=ro", uri=True) as verify:
            assert verify.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0] == 6
        writer = journal.repository.catalog._catalogs[shard]._db
        assert writer.execute("PRAGMA journal_size_limit").fetchone()[0] == 67108864
    finally:
        journal.close()


def test_embedded_receipts_keep_group_boundaries_and_ack_after_fsync(tmp_path, monkeypatch):
    """Use one writer for mixed groups, never split a receipt, never publish early."""
    entered, release = Event(), Event()
    writes = []
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "embedded.spool"), lambda rows: (True,) * len(rows),
        append_batch_wait_seconds=0, append_ack_timeout_seconds=5,
    )
    original = recorder.spool.append_many

    def blocked_first(payloads):
        writes.append(tuple(row["record"]["provider_sequence_number"] for row in payloads))
        if len(writes) == 1:
            entered.set()
            assert release.wait(4)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked_first)
    recorder.start()
    try:
        first = recorder.submit_records((_record(provider_sequence_number=1),))
        assert entered.wait(2)
        second = recorder.submit_records(tuple(_record(provider_sequence_number=i) for i in range(2, 42)))
        third = recorder.submit_records(tuple(_record(provider_sequence_number=i) for i in range(42, 82)))
        assert not first.done() and not second.done() and not third.done()
        release.set()
        for receipt in (first, second, third):
            assert receipt.result(4) == (True, None)
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 81, timeout=4)
        assert writes == [(1,), tuple(range(2, 42)), tuple(range(42, 82))]
        assert recorder.snapshot()["append_ack_count"] == 81
    finally:
        release.set()
        recorder.close()


def test_embedded_receipt_deadline_fences_blocked_writer_and_preserves_late_frames(tmp_path, monkeypatch):
    """No synchronous waiter is needed to fence a stalled physical writer."""
    entered, release = Event(), Event()
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "timeout.spool"), lambda rows: (True,) * len(rows),
        append_batch_wait_seconds=0, append_ack_timeout_seconds=.15,
    )
    original = recorder.spool.append_many

    def blocked(payloads):
        entered.set()
        assert release.wait(4)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked)
    try:
        first = recorder.submit_records((_record(provider_sequence_number=1),))
        assert entered.wait(2)
        second = recorder.submit_records((_record(provider_sequence_number=2),))
        wakeups = []
        first._notify_when_done(lambda: wakeups.append("first"))
        second._notify_when_done(lambda: wakeups.append("second"))
        # Let the independent watchdog settle both without any caller wait.
        _wait_until(lambda: len(wakeups) == 2, timeout=2)
        for receipt in (first, second):
            with pytest.raises(SpoolRecorderError, match="deadline exceeded"):
                receipt.result(0)
        with pytest.raises(SpoolRecorderError, match="writer fenced"):
            recorder.submit_records((_record(provider_sequence_number=3),))
        release.set()
        _wait_until(lambda: recorder.snapshot()["append_late_durable_count"] == 1)
        assert recorder.snapshot()["spool_appended"] == 1
        assert recorder.snapshot()["append_ack_timeout_count"] == 1
        assert wakeups == ["first", "second"]
        assert len(list(recorder.spool.replay_with_offsets())) == 1
    finally:
        release.set()
        recorder.close()


def test_embedded_state_receipt_gates_live_publication_independently_of_materialization(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "market.sqlite3"), spool_path=str(tmp_path / "market.spool"),
        spool_append_batch_wait_seconds=0,
    )
    recorder = journal._spool_recorder
    entered, release = Event(), Event()
    original = recorder.spool.append_many

    def blocked(payloads):
        entered.set()
        assert release.wait(4)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked)
    state = SharedIndexMarketDataState(
        admit=journal.admit_with_sequence,
        submit_admission=journal.submit_admission,
        submit_batch_admission=journal.submit_batch_admission,
    )
    try:
        records = tuple(_record(provider_sequence_number=i) for i in range(1, 5))
        # A common key with strictly increasing source timestamps.
        admission = state.begin_batch(records)
        assert entered.wait(2)
        assert not admission.ticket.done()
        assert state.snapshot()["accepted_ticks"] == 0
        release.set()
        assert admission.ticket.result(3) == (True, None)
        # History materializer has not even started, yet physical spool
        # durability is established. Only the keyed lane can publish now.
        assert recorder.snapshot()["sqlite_committed"] == 0
        for i in range(len(records)):
            assert admission.resume_one(i, None)
        assert state.snapshot()["accepted_ticks"] == 4
        journal.start()
        _wait_until(lambda: recorder.snapshot()["sqlite_committed"] == 4, timeout=4)
    finally:
        release.set()
        journal.close()


def test_embedded_receipts_share_record_capacity_and_close_drains_without_early_ack(tmp_path, monkeypatch):
    """No hidden second queue; capacity and shutdown remain fail-closed."""
    entered, release = Event(), Event()
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "bounded.spool"), lambda rows: (True,) * len(rows),
        max_pending_append_requests=3, append_batch_wait_seconds=0,
        append_ack_timeout_seconds=5,
    )
    original = recorder.spool.append_many
    def blocked(rows):
        entered.set()
        assert release.wait(4)
        return original(rows)
    monkeypatch.setattr(recorder.spool, "append_many", blocked)
    try:
        receipt = recorder.submit_records(tuple(_record(provider_sequence_number=i) for i in (1, 2)))
        assert entered.wait(2)
        pending = recorder.submit_records((_record(provider_sequence_number=3),))
        with pytest.raises(SpoolRecorderError, match="queue is full"):
            recorder.submit_records((_record(provider_sequence_number=4),))
        assert not receipt.done() and not pending.done()
        assert recorder.snapshot()["append_queue_high_watermark"] == 3
        with pytest.raises(TimeoutError, match="append worker did not drain"):
            recorder.close(timeout=.01)
        with pytest.raises(RuntimeError, match="closing"):
            recorder.submit_records((_record(provider_sequence_number=5),))
        release.set()
        assert receipt.result(3) == (True, None)
        assert pending.result(3) == (True, None)
        assert len(list(recorder.spool.replay())) == 3
    finally:
        release.set()
        recorder.close()
    assert not recorder._append_watchdog_thread.is_alive()



def test_pressure_collection_target_amortizes_bounded_sql_prefix_without_extending_watermark(monkeypatch):
    import app.market_data.shared_index_spool_recorder as module
    recorder = object.__new__(SharedIndexSpoolRecorder)
    recorder._batch_size = 128
    recorder._batch_wait_seconds = .012
    recorder._checkpoint_interval_seconds = .25
    recorder._checkpoint_max_frames = 512
    recorder._checkpoint_dirty_since = None
    recorder._last_storage_pressure_at = 20.
    monkeypatch.setattr(module, "monotonic", lambda: 20.1)
    assert recorder._collection_target_locked(512) == 128  # first visibility
    recorder._checkpoint_dirty_since = 20.
    assert recorder._collection_target_locked(412) == 256
    assert recorder._collection_target_locked(180) == 180
    assert recorder._collection_target_locked(12) == 12
    recorder._batch_wait_seconds = .003
    assert recorder._collection_target_locked(412) == 128
    recorder._batch_wait_seconds = .012
    recorder._last_storage_pressure_at = 19.
    assert recorder._collection_target_locked(412) == 128
