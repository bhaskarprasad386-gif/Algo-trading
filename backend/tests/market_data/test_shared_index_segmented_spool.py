"""Crash, ordering, reclamation and backpressure tests for new spool format."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from time import monotonic, sleep, time_ns
import json
import multiprocessing
import os
import stat

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool, SpoolCorruptionError, SpoolFullError
from app.market_data.shared_index_segmented_spool import SharedIndexSegmentedSpool
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder, SpoolRecorderError


def _frame(i):
    return {"i": i, "payload": "x" * 100}


def _append(spool, i):
    return spool.append(_frame(i))


def _new(path, **kwargs):
    return SharedIndexSegmentedSpool(path, segment_bytes=1, **kwargs)


def test_logical_offsets_remain_stable_across_seal_retire_and_reopen(tmp_path):
    path = tmp_path / "data.spool"
    with _new(path) as spool:
        offsets = [_append(spool, i) for i in range(5)]
        assert offsets[0] == 0
        assert spool.snapshot()["segments"] == 5
        assert spool.reclaim_committed_prefix(offsets[2]) == offsets[2]
        assert spool.start_offset == offsets[2]
        assert spool.snapshot()["logical_end_offset"] > offsets[-1]
        assert spool.snapshot()["bytes"] == spool.snapshot()["logical_end_offset"] - offsets[2]
        assert spool.reclaim_committed_prefix(offsets[2]) == 0
        with pytest.raises(ValueError, match="retained"):
            list(spool.replay(after_offset=0))
        with pytest.raises(ValueError, match="boundary"):
            list(spool.replay(after_offset=offsets[2] + 1))
        assert spool.snapshot()["segment_rotations"] == 4
        assert spool.snapshot()["segments_reclaimed"] == 2
    with _new(path) as spool:
        assert list(spool.replay(after_offset=offsets[2])) == [(offsets[i], _frame(i)) for i in range(2, 5)]
        next_offset = _append(spool, 5)
        assert next_offset > offsets[-1]
        assert spool.reclaim_committed_prefix(next_offset) > 0
        assert [payload["i"] for _, payload in spool.replay(after_offset=next_offset)] == [5]


def test_rollover_file_and_directory_sync_metrics_are_independent(tmp_path, monkeypatch):
    # No wall-clock performance assertion: prove that both mandatory fsync
    # phases are counted, including initial segment creation, without
    # changing durable publication or the number of sync operations.
    original_fsync = os.fsync
    sync_calls = {"file": 0, "directory": 0}

    def tracked_fsync(fd):
        kind = "directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file"
        sync_calls[kind] += 1
        return original_fsync(fd)

    monkeypatch.setattr(os, "fsync", tracked_fsync)
    with _new(tmp_path / "data.spool") as spool:
        before = spool.snapshot()
        assert before["rollover_file_sync_count"] == 1
        assert before["rollover_dir_sync_count"] == 1
        _append(spool, 0)
        _append(spool, 1)  # segment_bytes=1 forces a rollover
        after = spool.snapshot()
        assert after["segment_rotations"] == 1
        assert after["rollover_file_sync_count"] == 2
        assert after["rollover_dir_sync_count"] == 2
        assert after["rollover_file_sync_max_ns"] >= 0
        assert after["rollover_dir_sync_max_ns"] >= 0
        assert [row["i"] for _, row in spool.replay()] == [0, 1]
    assert sync_calls["file"] >= 4
    assert sync_calls["directory"] >= 2


def test_reclaim_does_not_hold_append_or_read_lock_during_floor_sync(tmp_path, monkeypatch):
    with _new(tmp_path / "data.spool") as spool:
        _append(spool, 0)
        checkpoint = _append(spool, 1)
        started, release = Event(), Event()
        write_floor = spool._write_floor

        def delayed(floor):
            started.set()
            assert release.wait(5)
            write_floor(floor)

        monkeypatch.setattr(spool, "_write_floor", delayed)
        with ThreadPoolExecutor(max_workers=2) as pool:
            reclaim = pool.submit(spool.reclaim_committed_prefix, checkpoint)
            assert started.wait(3)
            try:
                # A real append, fsync and new replay complete while
                # maintenance still awaits its own floor durability.
                next_offset = pool.submit(_append, spool, 2).result(timeout=2)
                assert next_offset > checkpoint
                assert [row["i"] for _, row in spool.replay(after_offset=checkpoint)] == [1, 2]
                assert not reclaim.done()
            finally:
                release.set()
            assert reclaim.result(timeout=3) == checkpoint
        assert [row["i"] for _, row in spool.replay(after_offset=checkpoint)] == [1, 2]


def test_pinned_reclaimed_bytes_remain_charged_until_reader_releases(tmp_path):
    size = len(SharedIndexDurableSpool._frame(_frame(0)))
    with _new(tmp_path / "data.spool", max_bytes=size * 3) as spool:
        offsets = [_append(spool, i) for i in range(3)]
        reader = spool.replay()
        assert next(reader)[1] == _frame(0)
        assert spool.reclaim_committed_prefix(offsets[2]) == offsets[2]
        assert spool.snapshot()["pinned_retired_bytes"] == size * 2
        assert spool.snapshot()["stored_segments"] == 3
        with pytest.raises(SpoolFullError):
            _append(spool, 3)
        assert [row["i"] for _, row in reader] == [1, 2]
        assert spool.snapshot()["pinned_retired_bytes"] == 0
        assert spool.snapshot()["bytes"] == size
        _append(spool, 3)


def test_group_uses_one_segment_and_no_publication_before_fsync(tmp_path, monkeypatch):
    with _new(tmp_path / "data.spool") as spool:
        _append(spool, 0)
        # Create new active segment, then block the actual append fsync,
        # not the empty-file/parent-directory fsync at rollover.
        original_fsync = os.fsync
        started, release = Event(), Event()

        def blocked(fd):
            if stat.S_ISREG(os.fstat(fd).st_mode) and os.fstat(fd).st_size > 0 and fd != spool._segments[0].fd:
                started.set()
                assert release.wait(5)
            original_fsync(fd)

        monkeypatch.setattr(os, "fsync", blocked)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(spool.append_many, [_frame(i) for i in range(1, 9)])
            assert started.wait(3)
            try:
                assert [row["i"] for _, row in spool.replay()] == [0]
                assert not future.done()
                assert spool.snapshot()["segments"] == 2
            finally:
                release.set()
            offsets = future.result(timeout=3)
        monkeypatch.setattr(os, "fsync", original_fsync)
        assert len(offsets) == 8
        assert [row["i"] for _, row in spool.replay()] == list(range(9))


def test_partial_append_rolls_back_whole_group(tmp_path, monkeypatch):
    with _new(tmp_path / "data.spool") as spool:
        _append(spool, 0)
        write = os.write
        calls = 0

        def fail(fd, data):
            nonlocal calls
            calls += 1
            if calls == 1:
                return write(fd, data[:11])
            raise OSError("simulated partial write")

        monkeypatch.setattr(os, "write", fail)
        with pytest.raises(OSError, match="partial write"):
            spool.append_many([_frame(1), _frame(2)])
        monkeypatch.setattr(os, "write", write)
        assert [row["i"] for _, row in spool.replay()] == [0]
        _append(spool, 3)
        assert [row["i"] for _, row in spool.replay()] == [0, 3]


def _exit_after_floor(path):
    spool = _new(path)
    offsets = [_append(spool, i) for i in range(5)]
    original = spool._write_floor

    def crash(floor):
        original(floor)
        # Exit after the durable floor and before any deletion.
        os._exit(73)

    spool._write_floor = crash
    spool.reclaim_committed_prefix(offsets[3])


def test_real_process_exit_after_floor_before_unlink_recovers_suffix(tmp_path):
    path = tmp_path / "crash.spool"
    child = multiprocessing.get_context("spawn").Process(target=_exit_after_floor, args=(str(path),))
    child.start()
    child.join(10)
    assert child.exitcode == 73
    assert len(list(Path(str(path) + ".segments").glob("*.log"))) == 5
    with _new(path) as spool:
        assert [row["i"] for _, row in spool.replay(after_offset=spool.start_offset)] == [3, 4]
        assert spool.snapshot()["segments"] == 2
        assert len(list(spool.directory.glob("*.log"))) == 2
        _append(spool, 5)
        assert [row["i"] for _, row in spool.replay(after_offset=spool.start_offset)] == [3, 4, 5]


def test_torn_active_tail_recovers_but_torn_sealed_segment_fails(tmp_path):
    path = tmp_path / "data.spool"
    with _new(path) as spool:
        offsets = [_append(spool, i) for i in range(3)]
        active = spool._segment_path(offsets[-1])
        first = spool._segment_path(offsets[0])
    with active.open("ab") as f:
        f.write(b"torn")
        f.flush()
        os.fsync(f.fileno())
    with _new(path) as spool:
        assert [row["i"] for _, row in spool.replay()] == [0, 1, 2]
    with first.open("ab") as f:
        f.write(b"torn")
    with pytest.raises(SpoolCorruptionError):
        _new(path)


def test_missing_middle_segment_and_corrupt_floor_fail_closed(tmp_path):
    path = tmp_path / "data.spool"
    with _new(path) as spool:
        offsets = [_append(spool, i) for i in range(3)]
        middle = spool._segment_path(offsets[1])
    data = middle.read_bytes()
    middle.unlink()
    with pytest.raises(SpoolCorruptionError, match="noncontiguous"):
        _new(path)
    middle.write_bytes(data)
    with _new(path):
        pass
    (Path(str(path) + ".segments") / "floor").write_bytes(b"not a floor")
    with pytest.raises(SpoolCorruptionError, match="floor"):
        _new(path)


def test_format_switch_and_concurrent_owner_fail_closed(tmp_path):
    old = tmp_path / "old.spool"
    with SharedIndexDurableSpool(old):
        with pytest.raises(RuntimeError, match="active process owner"):
            _new(old)
    with pytest.raises(SpoolCorruptionError, match="legacy spool exists"):
        _new(old)
    new = tmp_path / "new.spool"
    with _new(new):
        with pytest.raises(RuntimeError, match="active process owner"):
            SharedIndexDurableSpool(new)
    with pytest.raises(SpoolCorruptionError, match="segmented spool exists"):
        SharedIndexDurableSpool(new)
    assert new.read_bytes() == SharedIndexSegmentedSpool.LEGACY_FENCE_MARKER
    # Even an older executable with no .segments directory check rejects
    # the marker with its existing complete-frame decoder.
    with pytest.raises(SpoolCorruptionError):
        SharedIndexDurableSpool._decode_frame(new.read_bytes()[:-1])
    orphan = tmp_path / "lost.spool"
    Path(str(orphan) + ".checkpoint").write_text('{"version":1,"offset":1}')
    with pytest.raises(SpoolCorruptionError, match="checkpoint"):
        _new(orphan)


def _record(i):
    return MarketDataRecord(InstrumentKey("NSE", "NSE", "NIFTY"), "NIFTY",
                            InstrumentType.INDEX, time_ns() + i, ltp=100 + i)


def _wait(predicate, timeout=5):
    until = monotonic() + timeout
    while monotonic() < until:
        if predicate():
            return
        sleep(.01)
    assert predicate()


def test_recorder_reclaims_only_persisted_checkpoint_and_never_rebases(tmp_path):
    path = str(tmp_path / "data.spool")
    committed = []
    def commit(requests):
        committed.extend(r["record"].ltp for r in requests)
        return (True,) * len(requests)
    recorder = SharedIndexSpoolRecorder(path, commit, segmented_spool=True, segment_bytes=1,
                                        checkpoint_interval_seconds=.25, batch_wait_seconds=0)
    recorder.start()
    try:
        for i in range(5):
            recorder.append(_record(i))
        _wait(lambda: recorder.snapshot()["spool_segment_reclaims"] > 0)
        state = recorder.snapshot()
        assert state["spool"]["start_offset"] > 0
        assert state["checkpoint_offset"] >= state["spool"]["start_offset"]
        assert state["spool"]["logical_end_offset"] == state["committed_offset"]
        assert state["pending_bytes"] == state["sqlite_pending_bytes"] == 0
        assert state["spool_compactions"] == 0
        assert committed == [100, 101, 102, 103, 104]
    finally:
        recorder.close()
    previous = json.loads(Path(path + ".checkpoint").read_text())["offset"]
    reopened = SharedIndexSpoolRecorder(path, commit, segmented_spool=True, segment_bytes=1,
                                       batch_wait_seconds=0)
    reopened.start()
    try:
        assert reopened.append(_record(5)) == previous
        _wait(lambda: reopened.snapshot()["sqlite_committed"] == 1)
        assert committed == [100, 101, 102, 103, 104, 105]
    finally:
        reopened.close()
    # A checkpoint behind the durable retirement floor cannot silently skip
    # unavailable records. Constructor failure must release the owner lease.
    Path(path + ".checkpoint").write_text('{"version":1,"offset":0}')
    for _ in range(2):
        with pytest.raises(ValueError, match="retained"):
            SharedIndexSpoolRecorder(path, commit, segmented_spool=True)



def test_recent_append_does_not_defer_eligible_segment_retirement(tmp_path, monkeypatch):
    """Both the active-only no-op and sealed-prefix retirement stay live."""
    committed = []
    def commit(rows):
        committed.extend(row["record"].ltp for row in rows)
        return (True,) * len(rows)
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "busy-retire.spool"), commit, segmented_spool=True,
        segment_bytes=1, checkpoint_interval_seconds=0, batch_wait_seconds=0,
        exclusive_append=True,
    )
    # Hold the busy predicate true regardless of host scheduling speed. The
    # real spool and recovery cursor still cross their fsync boundaries.
    monkeypatch.setattr(recorder, "_append_recently_active_locked", lambda: True)
    try:
        recorder.start()
        assert recorder.append(_record(0)) == 0
        _wait(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        first = recorder.snapshot()
        assert first["spool"]["reclaim_noop_fast_path_count"] >= 1
        assert first["spool"]["start_offset"] == 0
        second_offset = recorder.append(_record(1))
        _wait(lambda: recorder.snapshot()["sqlite_committed"] == 2)
        state = recorder.snapshot()
        assert not state["failed"]
        assert state["spool"]["start_offset"] == second_offset
        assert state["checkpoint_offset"] == recorder._load_checkpoint()
        assert state["checkpoint_offset"] > second_offset
        assert committed == [100, 101]
    finally:
        recorder.close()


def test_partial_unlink_failure_fences_then_reopens_from_durable_floor(tmp_path, monkeypatch):
    path = tmp_path / "data.spool"
    with _new(path) as spool:
        offsets = [_append(spool, i) for i in range(5)]
        original = Path.unlink
        calls = 0

        def fail_during_retire(self, *args, **kwargs):
            nonlocal calls
            if self.parent == spool.directory and self.suffix == ".log":
                calls += 1
                if calls == 2:
                    raise OSError("simulated reclamation interruption")
            return original(self, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", fail_during_retire)
        with pytest.raises(OSError, match="interruption"):
            spool.reclaim_committed_prefix(offsets[3])
        assert spool.snapshot()["failed"]
        with pytest.raises(SpoolCorruptionError, match="fenced"):
            _append(spool, 5)
        monkeypatch.setattr(Path, "unlink", original)
    with _new(path) as spool:
        assert spool.start_offset == offsets[3]
        assert [row["i"] for _, row in spool.replay(after_offset=spool.start_offset)] == [3, 4]
        assert len(list(spool.directory.glob("*.log"))) == 2


def test_checkpoint_failure_does_not_retire_uncovered_segments(tmp_path, monkeypatch):
    path = str(tmp_path / "data.spool")
    committed = set()
    def commit(requests):
        result = []
        for row in requests:
            identity = row["receive_identity_ns"]
            result.append(identity not in committed)
            committed.add(identity)
        return tuple(result)
    recorder = SharedIndexSpoolRecorder(path, commit, segmented_spool=True, segment_bytes=1,
                                        checkpoint_interval_seconds=0, batch_wait_seconds=0)
    original = recorder._save_checkpoint
    recorder.append(_record(0))
    recorder.append(_record(1))

    def fail(offset):
        raise OSError("simulated checkpoint sync failure")

    monkeypatch.setattr(recorder, "_save_checkpoint", fail)
    recorder.start()
    try:
        _wait(lambda: recorder.snapshot()["failed"])
        assert recorder.snapshot()["checkpoint_offset"] == 0
        assert recorder.spool.start_offset == 0
        assert len(list(recorder.spool.replay())) == 2
        assert len(committed) == 2
        monkeypatch.setattr(recorder, "_save_checkpoint", original)
        _wait(recorder.retry_after_failure)
        _wait(lambda: recorder.snapshot()["spool_segment_reclaims"] > 0)
        assert recorder.snapshot()["sqlite_duplicates"] == 2
        assert len(committed) == 2
    finally:
        recorder.close()


def test_descriptor_bound_includes_pinned_retired_files(tmp_path, monkeypatch):
    monkeypatch.setattr(SharedIndexSegmentedSpool, "MAX_SEGMENTS", 2)
    with _new(tmp_path / "data.spool") as spool:
        _append(spool, 0)
        checkpoint = _append(spool, 1)
        reader = spool.replay()
        next(reader)
        spool.reclaim_committed_prefix(checkpoint)
        with pytest.raises(SpoolFullError, match="file limit"):
            _append(spool, 2)
        reader.close()
        _append(spool, 2)
        assert spool.snapshot()["stored_segments"] == 2

def test_active_reader_prevents_owner_retirement_and_unaccounted_pins(tmp_path):
    path = tmp_path / "data.spool"
    spool = _new(path)
    _append(spool, 0)
    reader = spool.replay()
    next(reader)
    with pytest.raises(RuntimeError, match="readers to retire"):
        spool.close()
    with pytest.raises(RuntimeError, match="active process owner"):
        _new(path)
    reader.close()
    spool.close()
    with _new(path) as reopened:
        assert [row["i"] for _, row in reopened.replay()] == [0]


def test_missing_downgrade_marker_or_segment_directory_fails_closed(tmp_path):
    path = tmp_path / "data.spool"
    with _new(path) as spool:
        _append(spool, 0)
    marker = path.read_bytes()
    path.unlink()
    with pytest.raises(SpoolCorruptionError, match="without durable format marker"):
        _new(path)
    path.write_bytes(marker)
    directory = Path(str(path) + ".segments")
    directory.rename(tmp_path / "preserved-segments")
    with pytest.raises(SpoolCorruptionError, match="without segment directory"):
        _new(path)

def test_exclusive_child_group_has_no_second_worker_and_rejects_overlap(tmp_path, monkeypatch):
    path = str(tmp_path / "exclusive.spool")
    recorder = SharedIndexSpoolRecorder(path, lambda rows: (True,) * len(rows),
                                        segmented_spool=True, exclusive_append=True,
                                        max_pending_append_requests=8)
    original = recorder.spool.append_many
    entered, release = Event(), Event()

    def held(rows):
        entered.set()
        assert release.wait(5)
        return original(rows)

    monkeypatch.setattr(recorder.spool, "append_many", held)
    try:
        with pytest.raises(SpoolRecorderError, match="queue is full"):
            recorder.append_records(tuple(_record(i) for i in range(9)))
        with ThreadPoolExecutor(max_workers=1) as pool:
            ack = pool.submit(recorder.append_records, tuple(_record(i) for i in range(8)))
            assert entered.wait(3)
            try:
                snapshot = recorder.snapshot()
                assert snapshot["append_in_flight"] == 8
                assert snapshot["append_queue_depth"] == 0
                assert not snapshot["append_worker_alive"]
                assert snapshot["append_execution"] == "EXCLUSIVE_IPC_OWNER"
                with pytest.raises(SpoolRecorderError, match="in flight"):
                    recorder.append(_record(91))
                assert list(recorder.spool.replay()) == []
                assert not ack.done()
            finally:
                release.set()
            assert len(ack.result(timeout=3)) == 8
        assert len(list(recorder.spool.replay())) == 8
        assert recorder.snapshot()["append_in_flight"] == 0
        assert recorder.snapshot()["spool_append_batches"] == 1
    finally:
        recorder.close()


def test_exclusive_late_durable_group_never_gets_ack(tmp_path, monkeypatch):
    recorder = SharedIndexSpoolRecorder(str(tmp_path / "late.spool"),
                                        lambda rows: (True,) * len(rows),
                                        segmented_spool=True, exclusive_append=True,
                                        append_ack_timeout_seconds=.025)
    original = recorder.spool.append_many

    def slow(rows):
        sleep(.06)
        return original(rows)

    monkeypatch.setattr(recorder.spool, "append_many", slow)
    try:
        with pytest.raises(SpoolRecorderError, match="deadline exceeded"):
            recorder.append_records((_record(1), _record(2)))
        metrics = recorder.snapshot()
        assert metrics["failed"]
        assert metrics["append_ack_timeout_count"] == 1
        assert metrics["append_late_durable_count"] == 2
        assert metrics["append_in_flight"] == 0
        assert len(list(recorder.spool.replay())) == 2
    finally:
        recorder.close()


def test_noop_reclaim_skips_maintenance_mutex_and_rechecks_same_checkpoint_after_rollover(tmp_path):
    with _new(tmp_path / "data.spool") as spool:
        _append(spool, 0)
        checkpoint = spool.snapshot()["logical_end_offset"]
        # A checkpoint covering the active segment cannot retire it yet.
        # The no-op must complete without waiting for the maintenance mutex.
        with ThreadPoolExecutor(max_workers=1) as pool:
            with spool._maintenance_lock:
                future = pool.submit(spool.reclaim_committed_prefix, checkpoint)
                assert future.result(timeout=2) == 0
        assert spool.snapshot()["reclaim_noop_fast_path_count"] == 1
        assert spool.snapshot()["segments"] == 1
        assert _append(spool, 1) == checkpoint
        # The same durable checkpoint becomes eligible when the segment seals.
        assert spool.reclaim_committed_prefix(checkpoint) == checkpoint
        assert spool.start_offset == checkpoint
        assert [row["i"] for _, row in spool.replay(after_offset=checkpoint)] == [1]


def test_noop_reclaim_still_validates_checkpoint_and_failure_state(tmp_path):
    with _new(tmp_path / "data.spool") as spool:
        _append(spool, 0)
        with pytest.raises(ValueError, match="outside retained"):
            spool.reclaim_committed_prefix(spool.snapshot()["logical_end_offset"] + 1)
        _append(spool, 1)
        assert spool.reclaim_committed_prefix(0) == 0
        assert spool.snapshot()["reclaim_noop_fast_path_count"] == 1
        spool._fail("injected failure")
        with pytest.raises(SpoolCorruptionError, match="fenced"):
            spool.reclaim_committed_prefix(0)
        assert spool.snapshot()["reclaim_noop_fast_path_count"] == 1


def test_segment_frame_scan_exact_offsets_with_short_reads_and_large_chunk(tmp_path, monkeypatch):
    import os
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool
    from app.market_data.shared_index_segmented_spool import SharedIndexSegmentedSpool
    payloads = [{"id": n, "value": "x" * (n % 11)} for n in range(250)]
    frames = [SharedIndexDurableSpool._frame(row) for row in payloads]
    path = tmp_path / "raw-segment"
    path.write_bytes(b"".join(frames))
    fd = os.open(path, os.O_RDONLY)
    try:
        expected = []
        cursor = 0
        for frame, payload in zip(frames, payloads):
            expected.append((cursor, cursor+len(frame), payload))
            cursor += len(frame)
        assert list(SharedIndexSegmentedSpool._frames(fd, 0, cursor)) == expected
        pread = os.pread
        monkeypatch.setattr(os, "pread", lambda fd, size, offset: pread(fd, min(size, 17), offset))
        assert list(SharedIndexSegmentedSpool._frames(fd, 0, cursor)) == expected
    finally:
        os.close(fd)


def test_exclusive_identity_reservation_latency_metrics_are_reported(tmp_path):
    """Every exclusive durable group reports identity timing without changing ACK semantics."""
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "identity-timing.spool"),
        lambda rows: (True,) * len(rows),
        segmented_spool=True, exclusive_append=True,
    )
    try:
        before = recorder.snapshot()
        assert before["exclusive_identity_reservation_count"] == 0
        offsets = recorder.append_records((_record(1), _record(2)))
        assert len(offsets) == 2
        after = recorder.snapshot()
        assert after["exclusive_identity_reservation_count"] == 1
        assert after["exclusive_identity_reservation_total_ns"] >= 0
        assert after["exclusive_identity_reservation_max_ns"] >= 0
        assert len(list(recorder.spool.replay())) == 2
    finally:
        recorder.close()
