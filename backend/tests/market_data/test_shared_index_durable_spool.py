from __future__ import annotations

import os

import pytest

from app.market_data.shared_index_durable_spool import (
    SharedIndexDurableSpool,
    SpoolCorruptionError,
)


def test_spool_acknowledged_frames_survive_close_and_reopen(tmp_path):
    path = tmp_path / "shared-index.spool"
    with SharedIndexDurableSpool(path) as spool:
        first = spool.append({"event_id": "a", "ltp": 101.25})
        second = spool.append({"event_id": "b", "ltp": 102.5})
        assert second > first
        assert spool.snapshot()["durability"] == "fsync_per_append_batch"

    with SharedIndexDurableSpool(path) as recovered:
        assert list(recovered.replay()) == [
            (first, {"event_id": "a", "ltp": 101.25}),
            (second, {"event_id": "b", "ltp": 102.5}),
        ]


def test_spool_truncates_only_an_incomplete_final_frame(tmp_path):
    path = tmp_path / "torn-tail.spool"
    spool = SharedIndexDurableSpool(path)
    first_offset = spool.append({"event_id": "complete"})
    spool.close()
    complete_size = path.stat().st_size
    with path.open("ab") as handle:
        handle.write(b'{"body":{"version":1,"payload":')
        handle.flush()
        os.fsync(handle.fileno())

    with SharedIndexDurableSpool(path) as recovered:
        assert path.stat().st_size == complete_size
        assert list(recovered.replay()) == [(first_offset, {"event_id": "complete"})]


def test_spool_fails_closed_on_checksum_corruption_in_complete_frame(tmp_path):
    path = tmp_path / "corrupt.spool"
    with SharedIndexDurableSpool(path) as spool:
        spool.append({"event_id": "must-not-be-skipped"})
    data = bytearray(path.read_bytes())
    data[data.index(b"must-not-be-skipped")] = ord("X")
    path.write_bytes(data)

    with pytest.raises(SpoolCorruptionError, match="checksum mismatch"):
        SharedIndexDurableSpool(path)


def test_spool_replay_cursor_is_validated_and_returns_suffix(tmp_path):
    path = tmp_path / "cursor.spool"
    with SharedIndexDurableSpool(path) as spool:
        first = spool.append({"event_id": "one"})
        second = spool.append({"event_id": "two"})
        assert list(spool.replay(after_offset=second)) == [(second, {"event_id": "two"})]
        with pytest.raises(ValueError, match="non-negative"):
            list(spool.replay(after_offset=-1))
        with pytest.raises(ValueError, match="non-negative"):
            list(spool.replay(after_offset=True))
        assert first < second


def test_spool_append_after_close_is_rejected(tmp_path):
    spool = SharedIndexDurableSpool(tmp_path / "closed.spool")
    spool.close()
    with pytest.raises(RuntimeError, match="closed"):
        spool.append({"event_id": "late"})


def test_spool_replay_rejects_non_boundary_and_out_of_range_cursors(tmp_path):
    path = tmp_path / "cursor-boundary.spool"
    with SharedIndexDurableSpool(path) as spool:
        start = spool.append({"event_id": "first"})
        spool.append({"event_id": "second"})
        size = path.stat().st_size
        with pytest.raises(ValueError, match="frame boundary"):
            list(spool.replay(after_offset=start + 1))
        with pytest.raises(ValueError, match="exceeds spool size"):
            list(spool.replay(after_offset=size + 1))


def test_spool_rejects_frame_larger_than_recovery_limit(tmp_path):
    with SharedIndexDurableSpool(tmp_path / "oversized.spool") as spool:
        with pytest.raises(ValueError, match="1 MiB"):
            spool.append({"payload": "x" * (1024 * 1024)})


def test_spool_streams_multiple_chunks_in_order(tmp_path):
    path = tmp_path / "multi-chunk.spool"
    payloads = [{"event_id": str(index), "payload": "x" * 12000} for index in range(12)]
    with SharedIndexDurableSpool(path) as spool:
        offsets = [spool.append(payload) for payload in payloads]
        replayed = list(spool.replay())
    assert [offset for offset, _ in replayed] == offsets
    assert [payload for _, payload in replayed] == payloads



def test_spool_compacts_only_committed_prefix_and_preserves_tail(tmp_path):
    path = tmp_path / "compact.spool"
    with SharedIndexDurableSpool(path) as spool:
        first = spool.append({"event_id": "committed"})
        second = spool.append({"event_id": "pending"})
        third = spool.append({"event_id": "also-pending"})
        reclaimed = spool.compact_prefix(second)
        assert reclaimed == second
        assert list(spool.replay()) == [
            (0, {"event_id": "pending"}),
            (len(spool._frame({"event_id": "pending"})), {"event_id": "also-pending"}),
        ]
        assert path.stat().st_size < third + len(spool._frame({"event_id": "also-pending"}))
        assert first == 0



def test_spool_enforces_single_process_owner_for_safe_compaction(tmp_path):
    path = tmp_path / "exclusive-owner.spool"
    first = SharedIndexDurableSpool(path)
    try:
        with pytest.raises(RuntimeError, match="active process owner"):
            SharedIndexDurableSpool(path)
    finally:
        first.close()
    with SharedIndexDurableSpool(path) as reopened:
        assert reopened.snapshot()["enabled"] is True



def test_spool_partial_write_is_rolled_back_before_next_append(tmp_path, monkeypatch):
    import app.market_data.shared_index_durable_spool as spool_module

    path = tmp_path / "partial-write.spool"
    with SharedIndexDurableSpool(path) as spool:
        spool.append({"event_id": "before"})
        original_size = path.stat().st_size
        original_write = spool_module.os.write
        calls = 0

        def partial_then_fail(fd, data):
            nonlocal calls
            calls += 1
            if calls == 1:
                return original_write(fd, data[:7])
            raise OSError("simulated disk full after partial frame")

        monkeypatch.setattr(spool_module.os, "write", partial_then_fail)
        with pytest.raises(OSError, match="simulated disk full"):
            spool.append({"event_id": "unacknowledged"})
        assert path.stat().st_size == original_size
        assert spool.snapshot()["failed"] is False

        monkeypatch.setattr(spool_module.os, "write", original_write)
        spool.append({"event_id": "after"})
        assert [payload["event_id"] for _, payload in spool.replay()] == [
            "before", "after"
        ]


def test_spool_fences_admission_when_partial_write_rollback_fails(tmp_path, monkeypatch):
    import app.market_data.shared_index_durable_spool as spool_module

    path = tmp_path / "rollback-failure.spool"
    with SharedIndexDurableSpool(path) as spool:
        original_write = spool_module.os.write

        def partial_then_fail(fd, data):
            original_write(fd, data[:7])
            raise OSError("simulated disk full")

        def fail_truncate(_fd, _size):
            raise OSError("simulated rollback failure")

        monkeypatch.setattr(spool_module.os, "write", partial_then_fail)
        monkeypatch.setattr(spool_module.os, "ftruncate", fail_truncate)
        with pytest.raises(OSError, match="rollback was not durable"):
            spool.append({"event_id": "uncertain"})
        assert spool.snapshot()["failed"] is True
        with pytest.raises(RuntimeError, match="spool is fenced"):
            spool.append({"event_id": "must-be-rejected"})



def test_spool_fsync_failure_rolls_back_unacknowledged_frame(tmp_path, monkeypatch):
    import app.market_data.shared_index_durable_spool as spool_module

    path = tmp_path / "fsync-failure.spool"
    with SharedIndexDurableSpool(path) as spool:
        spool.append({"event_id": "before"})
        original_size = path.stat().st_size
        original_fsync = spool_module.os.fsync
        calls = 0

        def fail_first_fsync(fd):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("simulated spool fsync failure")
            return original_fsync(fd)

        monkeypatch.setattr(spool_module.os, "fsync", fail_first_fsync)
        with pytest.raises(OSError, match="simulated spool fsync failure"):
            spool.append({"event_id": "not-acknowledged"})
        assert path.stat().st_size == original_size
        assert spool.snapshot()["failed"] is False

        monkeypatch.setattr(spool_module.os, "fsync", original_fsync)
        spool.append({"event_id": "after"})
        assert [payload["event_id"] for _, payload in spool.replay()] == [
            "before", "after"
        ]


def test_checkpoint_replay_reads_only_suffix_and_boundary(tmp_path, monkeypatch):
    from itertools import islice

    path = tmp_path / "large-prefix.spool"
    with SharedIndexDurableSpool(path) as spool:
        payloads = [{"id": i, "text": "x" * 12000 + "\n"} for i in range(160)]
        offsets = spool.append_many(payloads)
        cursor = offsets[150]
        calls = []
        original = os.pread

        def measured(fd, size, offset):
            calls.append((offset, size))
            return original(fd, size, offset)

        monkeypatch.setattr(os, "pread", measured)
        replay = spool.replay(after_offset=cursor)
        try:
            assert list(islice(replay, 2)) == list(zip(offsets[150:152], payloads[150:152]))
        finally:
            replay.close()
        assert calls[0] == (cursor - 1, 1)
        assert all(offset >= cursor for offset, _ in calls[1:])
        assert sum(size for _, size in calls) <= 65537
        assert list(spool.replay(after_offset=path.stat().st_size)) == []
        with pytest.raises(ValueError, match="frame boundary"):
            list(spool.replay(after_offset=cursor + 1))


def test_complete_oversized_frame_is_rejected_during_recovery(tmp_path):
    import hashlib

    path = tmp_path / "oversized-complete.spool"
    body = {"version": 1, "payload": {"text": "x" * SharedIndexDurableSpool.MAX_FRAME_BYTES}}
    digest = hashlib.sha256(SharedIndexDurableSpool._canonical(body)).hexdigest()
    path.write_bytes(SharedIndexDurableSpool._canonical({"body": body, "sha256": digest}) + b"\n")
    with pytest.raises(SpoolCorruptionError, match="1 MiB"):
        SharedIndexDurableSpool(path)


def test_checkpoint_replay_still_detects_suffix_checksum_corruption(tmp_path):
    path = tmp_path / "suffix-corruption.spool"
    with SharedIndexDurableSpool(path) as spool:
        spool.append({"id": "committed"})
        cursor = spool.append({"id": "pending"})
        with path.open("r+b") as handle:
            handle.seek(cursor)
            frame = handle.readline()
            handle.seek(cursor)
            handle.write(frame.replace(b"pending", b"damaged"))
            handle.flush()
            os.fsync(handle.fileno())
        with pytest.raises(SpoolCorruptionError, match="checksum mismatch"):
            list(spool.replay(after_offset=cursor))


@pytest.mark.parametrize("large_concurrent_tail", [False, True])
def test_compaction_bulk_copy_allows_concurrent_durable_append(tmp_path, monkeypatch, large_concurrent_tail):
    from threading import Event, Thread

    path = tmp_path / "concurrent-compact.spool"
    with SharedIndexDurableSpool(path) as spool:
        committed = {"id": "committed"}
        pending = {"id": "pending", "text": "p" * 12000}
        _, cursor = spool.append_many([committed, pending])
        entered, release, append_done = Event(), Event(), Event()
        original_copy = spool._copy_extent
        results, errors = [], []
        late = (
            [{"id": "late-1", "text": "x" * 600000}, {"id": "late-2", "text": "y" * 600000}]
            if large_concurrent_tail else [{"id": "late"}]
        )

        def pause_bulk_copy(source, target, start, end):
            if not entered.is_set():
                entered.set()
                assert release.wait(5.0)
            original_copy(source, target, start, end)

        def compact():
            try:
                results.append(spool.compact_prefix(cursor))
            except Exception as exc:
                errors.append(exc)

        def append():
            try:
                spool.append_many(late)
            except Exception as exc:
                errors.append(exc)
            finally:
                append_done.set()

        monkeypatch.setattr(spool, "_copy_extent", pause_bulk_copy)
        compactor = Thread(target=compact)
        writer = Thread(target=append)
        compactor.start()
        try:
            assert entered.wait(1.0)
            writer.start()
            assert append_done.wait(2.0), "bulk compaction must not hold append lock"
        finally:
            release.set()
            compactor.join(5.0)
            if writer.ident is not None:
                writer.join(5.0)
        assert not errors
        assert not compactor.is_alive() and not writer.is_alive()
        assert results == [0 if large_concurrent_tail else cursor]
        expected = ([committed] if large_concurrent_tail else []) + [pending] + late
        assert [payload for _, payload in spool.replay()] == expected
        assert not list(tmp_path.glob("*.compact"))
        spool.append({"id": "after"})
    with SharedIndexDurableSpool(path) as reopened:
        assert [payload for _, payload in reopened.replay()] == expected + [{"id": "after"}]


def test_optimized_spool_frame_matches_legacy_canonical_bytes(monkeypatch):
    from hashlib import sha256

    payload = {"symbol": "निफ्टी☃", "nested": {"quoted": '"\n\\', "numbers": [1, 1.25, -0.0, None, False]},
               "record": {"b": 2, "a": "é"}}
    body = {"version": SharedIndexDurableSpool.VERSION, "payload": payload}
    canonical = SharedIndexDurableSpool._canonical
    expected = canonical({"body": body, "sha256": sha256(canonical(body)).hexdigest()}) + b"\n"
    count = 0
    def count_encoding(value):
        nonlocal count
        count += 1
        return canonical(value)
    with monkeypatch.context() as patch:
        patch.setattr(SharedIndexDurableSpool, "_canonical", staticmethod(count_encoding))
        encoded = SharedIndexDurableSpool._frame(payload)
    assert count == 1
    assert encoded == expected
    assert SharedIndexDurableSpool._decode_frame(encoded[:-1]) == payload
