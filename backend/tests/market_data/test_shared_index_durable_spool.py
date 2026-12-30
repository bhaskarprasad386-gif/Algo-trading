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


@pytest.mark.parametrize("fail_write_sync", [False, True])
def test_replay_pins_previous_durable_extent_during_inflight_append(tmp_path, monkeypatch, fail_write_sync):
    """A slow fsync must not block replay or expose unacknowledged bytes."""
    from threading import Event, Thread

    spool = SharedIndexDurableSpool(tmp_path / "inflight-extent.spool")
    original_fsync = os.fsync
    entered = Event()
    release = Event()
    reader_done = Event()
    reads = []
    errors = []

    def gated_sync(fd):
        if fd == spool._fd and not entered.is_set():
            entered.set()
            assert release.wait(5)
            if fail_write_sync:
                raise OSError("injected append fsync failure")
        return original_fsync(fd)

    def append():
        try:
            spool.append({"id": "pending"})
        except BaseException as exc:
            errors.append(exc)

    def replay():
        try:
            reads.extend(value for _, value in spool.replay())
        finally:
            reader_done.set()

    try:
        spool.append({"id": "durable"})
        durable_before = spool.snapshot()["published_durable_bytes"]
        monkeypatch.setattr(os, "fsync", gated_sync)
        writer = Thread(target=append)
        writer.start()
        assert entered.wait(3)
        assert spool.path.stat().st_size > durable_before
        reader = Thread(target=replay)
        reader.start()
        try:
            assert reader_done.wait(1), "replay blocked behind append fsync"
            assert reads == [{"id": "durable"}]
        finally:
            release.set()
            reader.join(5)
            writer.join(5)
        assert not writer.is_alive() and not reader.is_alive()
        if fail_write_sync:
            assert len(errors) == 1 and "injected append fsync failure" in str(errors[0])
            assert spool.snapshot()["published_durable_bytes"] == durable_before
            assert list(spool.replay()) == [(0, {"id": "durable"})]
        else:
            assert not errors
            assert [value for _, value in spool.replay()] == [{"id": "durable"}, {"id": "pending"}]
            assert spool.snapshot()["published_durable_bytes"] == spool.path.stat().st_size
    finally:
        release.set()
        spool.close()


def test_pinned_reader_survives_compaction_and_owner_close(tmp_path):
    spool = SharedIndexDurableSpool(tmp_path / "pinned-inode.spool")
    try:
        spool.append({"id": "first"})
        suffix = spool.append({"id": "second"})
        spool.append({"id": "third"})
        pinned = spool.replay()
        assert next(pinned) == (0, {"id": "first"})
        assert spool.compact_prefix(suffix) == suffix
        spool.append({"id": "fourth"})
        assert [value for _, value in spool.replay()] == [
            {"id": "second"}, {"id": "third"}, {"id": "fourth"},
        ]
        spool.close()
        # The old iterator retains the old inode AND the old fsynced extent.
        assert [value for _, value in pinned] == [{"id": "second"}, {"id": "third"}]
        with pytest.raises(RuntimeError, match="closed"):
            list(spool.replay())
    finally:
        spool.close()


@pytest.mark.parametrize("operation", ["append", "compact"])
def test_external_size_mutation_fences_durable_append_and_compaction(tmp_path, operation):
    with SharedIndexDurableSpool(tmp_path / "foreign-tail.spool") as spool:
        second = spool.append({"id": "first"})
        assert second == 0
        with spool.path.open("ab") as stream:
            stream.write(SharedIndexDurableSpool._frame({"id": "foreign"}))
        with pytest.raises(SpoolCorruptionError, match="size changed"):
            if operation == "append":
                spool.append({"id": "must-not-ack"})
            else:
                spool.compact_prefix(1)
        assert spool.snapshot()["failed"]
        with pytest.raises(SpoolCorruptionError, match="read extent is fenced"):
            list(spool.replay())


def test_replay_pins_old_inode_while_compaction_directory_sync_inflight(tmp_path, monkeypatch):
    """Compaction must not publish a new byte coordinate system before dir sync."""
    import stat
    from threading import Event, Thread

    spool = SharedIndexDurableSpool(tmp_path / "compact-publication.spool")
    entered = Event()
    release = Event()
    completed = Event()
    read_done = Event()
    errors = []
    reads = []
    original_sync = os.fsync

    def gated_sync(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            entered.set()
            assert release.wait(5)
        return original_sync(fd)

    def compact():
        try:
            spool.compact_prefix(suffix)
        except BaseException as exc:
            errors.append(exc)
        finally:
            completed.set()

    def replay():
        try:
            reads.extend(value for _, value in spool.replay())
        finally:
            read_done.set()

    try:
        spool.append({"id": "committed"})
        suffix = spool.append({"id": "retained"})
        monkeypatch.setattr(os, "fsync", gated_sync)
        worker = Thread(target=compact)
        worker.start()
        assert entered.wait(3)
        reader = Thread(target=replay)
        reader.start()
        try:
            assert read_done.wait(1), "replay blocked behind compaction fsync"
            assert reads == [{"id": "committed"}, {"id": "retained"}]
        finally:
            release.set()
            worker.join(5)
            reader.join(5)
        assert completed.is_set() and not errors
        assert list(spool.replay()) == [(0, {"id": "retained"})]
    finally:
        release.set()
        spool.close()


def test_published_extent_does_not_wait_for_append_file_lock(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool
    spool = SharedIndexDurableSpool(tmp_path / "extent.spool")
    try:
        spool.append({"value": 1})
        expected = spool.snapshot()["published_durable_bytes"]
        with ThreadPoolExecutor(max_workers=1) as pool:
            with spool._lock:
                pending = pool.submit(spool.published_durable_bytes)
                assert pending.result(timeout=1.0) == expected
    finally:
        spool.close()


@pytest.mark.parametrize("read_size", [257, 4096, 65536])
def test_replay_and_recovery_preserve_exact_offsets_across_short_reads(tmp_path, monkeypatch, read_size):
    import app.market_data.shared_index_durable_spool as spool_module

    path = tmp_path / "indexed-chunks.spool"
    payloads = [
        {"index": i, "value": "α" * (i % 13 * 91 + 1), "newline": "\n"}
        for i in range(90)
    ]
    with SharedIndexDurableSpool(path) as spool:
        offsets = spool.append_many(payloads)
        complete_end = path.stat().st_size
        expected = list(zip(offsets, (*offsets[1:], complete_end), payloads))
        original_pread = spool_module.os.pread

        def short_pread(fd, count, offset):
            return original_pread(fd, min(count, read_size), offset)

        monkeypatch.setattr(spool_module.os, "pread", short_pread)
        assert list(spool.replay_with_offsets()) == expected
        assert list(spool.replay_with_offsets(after_offset=offsets[17])) == expected[17:]
        iterator = spool.replay_with_offsets(after_offset=offsets[3])
        assert next(iterator) == expected[3]
        iterator.close()
    with path.open("ab") as handle:
        handle.write(b'{"torn":')
    with SharedIndexDurableSpool(path) as recovered:
        assert path.stat().st_size == complete_end
        assert list(recovered.replay_with_offsets()) == expected


# Freeze the exact affected v1 writer representation independently of the
# implementation under test. Angel depth records contain lists of mappings;
# checking only immediate dictionary values missed those nested key orders.
def _affected_v1_payload(identity, depth=None):
    record = dict.fromkeys((
        "ask", "ask_qty", "bid", "bid_qty", "close", "exchange",
        "exchange_timestamp_ns", "expiry", "expiry_type", "high",
        "instrument_type", "lot_size", "low", "ltp", "oi", "open",
        "option_type", "payload", "provider_sequence_number",
        "provider_session_id", "received_at_monotonic_ns",
        "received_at_wall_ns", "segment", "strike", "symbol",
        "tick_size", "timeframe", "timestamp_ns", "token",
        "underlying", "volume",
    ))
    record.update(
        exchange="NFO", segment="NFO", token="12345", symbol="NIFTY",
        instrument_type="FUTURE", timestamp_ns=identity,
        payload={"depth": [{"quantity": 25, "price": 101.25, "orders": 2}]
                 if depth is None else depth},
    )
    return {"receive_identity_ns": identity, "received_at_ns": identity, "record": record}


def _affected_v1_frame(payload):
    import hashlib
    import json

    body = json.dumps({"payload": payload, "version": 1}, sort_keys=False,
                      ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    return b'{"body":' + body + b',"sha256":"' + hashlib.sha256(body).hexdigest().encode("ascii") + b'"}\n'


@pytest.mark.parametrize("depth", [
    [{"quantity": 25, "price": 101.25, "orders": 2}],
    [[{"z": 2, "a": "निफ्टी☃"}]],
    [{"z": {"y": 1, "a": 2}, "a": [False, None, -0.0]}],
])
def test_nested_provider_data_is_canonical_without_warm_owner_proofs(tmp_path, depth):
    import hashlib
    import json

    payload = _affected_v1_payload(1, depth)
    body = {"payload": payload, "version": 1}
    canonical = json.dumps(body, sort_keys=True, ensure_ascii=False, allow_nan=False,
                           separators=(",", ":")).encode("utf-8")
    expected = b'{"body":' + canonical + b',"sha256":"' + hashlib.sha256(canonical).hexdigest().encode("ascii") + b'"}\n'
    assert _affected_v1_frame(payload) != expected
    path = tmp_path / "nested.spool"
    with SharedIndexDurableSpool(path) as spool:
        assert spool.append(payload) == 0
        assert path.read_bytes() == expected
        assert list(spool.replay()) == [(0, payload)]
    # A fresh process/owner does not have the writer's proof cache.
    with SharedIndexDurableSpool(path) as reopened:
        assert list(reopened.replay()) == [(0, payload)]
        assert path.read_bytes() == expected


@pytest.mark.parametrize("segmented", [False, True])
def test_mixed_v1_frames_survive_cold_restart_without_rewriting_offsets(tmp_path, monkeypatch, segmented):
    from app.market_data.shared_index_segmented_spool import SharedIndexSegmentedSpool

    first = {"event_id": "canonical-prefix"}
    legacy = _affected_v1_payload(2)
    legacy2 = _affected_v1_payload(3, [[{"z": 1, "a": 2}]])
    last = _affected_v1_payload(4)
    path = tmp_path / "mixed.spool"
    spool_type = SharedIndexSegmentedSpool if segmented else SharedIndexDurableSpool
    options = {"segment_bytes": 1} if segmented else {}

    with spool_type(path, **options) as spool:
        start = spool.append(first)
        # Simulate the exact historical writer, including its real fsync ACK
        # and volatile warm-cache behavior, rather than mocking the decoder.
        with monkeypatch.context() as patch:
            patch.setattr(SharedIndexDurableSpool, "_frame", staticmethod(_affected_v1_frame))
            old_start = spool.append(legacy)
            old2_start = spool.append(legacy2)
        assert list(spool.replay()) == [(0, first), (old_start, legacy), (old2_start, legacy2)]
        end = old2_start + len(_affected_v1_frame(legacy2))
        assert spool.at_verified_durable_end(end)
        expected = [
            (start, old_start, first),
            (old_start, old2_start, legacy),
            (old2_start, end, legacy2),
        ]
        assert list(spool.replay_with_offsets()) == expected

    def persisted_bytes():
        if segmented:
            return {p.name: p.read_bytes() for p in sorted(
                (tmp_path / "mixed.spool.segments").glob("*.log"))}
        return {path.name: path.read_bytes()}

    original = persisted_bytes()
    with spool_type(path, **options) as reopened:
        assert list(reopened.replay_with_offsets()) == expected
        assert list(reopened.replay_with_offsets(after_offset=old_start)) == expected[1:]
        assert list(reopened.replay_with_offsets(after_offset=end)) == []
        assert persisted_bytes() == original
        assert reopened.append(last) == end
        assert list(reopened.replay()) == [(0, first), (old_start, legacy), (old2_start, legacy2), (end, last)]
    with spool_type(path, **options) as reopened:
        assert list(reopened.replay()) == [(0, first), (old_start, legacy), (old2_start, legacy2), (end, last)]
        if segmented:
            assert all(persisted_bytes()[name] == data for name, data in original.items())
        else:
            assert path.read_bytes().startswith(original[path.name])


@pytest.mark.parametrize("mutation", ["value", "checksum", "duplicate_key", "whitespace", "foreign_shape"])
def test_legacy_compatibility_never_accepts_corrupt_or_foreign_frames(tmp_path, mutation):
    frame = _affected_v1_frame(_affected_v1_payload(2))
    if mutation == "value":
        frame = frame.replace(b'"quantity":25', b'"quantity":26')
    elif mutation == "checksum":
        index = frame.index(b',"sha256":"') + len(b',"sha256":"')
        frame = frame[:index] + (b"0" if frame[index:index+1] != b"0" else b"1") + frame[index+1:]
    elif mutation == "duplicate_key":
        frame = frame.replace(b'"quantity":25', b'"quantity":1,"quantity":25')
    elif mutation == "whitespace":
        frame = frame.replace(b'"quantity":25', b'"quantity": 25')
    else:
        frame = _affected_v1_frame({"z": 1, "a": 2})
    path = tmp_path / "corrupt.spool"
    path.write_bytes(frame)
    with pytest.raises(SpoolCorruptionError):
        SharedIndexDurableSpool(path)
    assert path.read_bytes() == frame


def test_legacy_frame_accepted_after_proof_cache_eviction(tmp_path, monkeypatch):
    from app.market_data.shared_index_durable_spool import _CanonicalFrameProofs

    monkeypatch.setattr(_CanonicalFrameProofs, "LIMIT", 1)
    path = tmp_path / "evicted.spool"
    old = _affected_v1_payload(1)
    with SharedIndexDurableSpool(path) as spool:
        with monkeypatch.context() as patch:
            patch.setattr(SharedIndexDurableSpool, "_frame", staticmethod(_affected_v1_frame))
            spool.append(old)
        second = spool.append({"event_id": "evicts-prior-proof"})
        assert list(spool.replay()) == [(0, old), (second, {"event_id": "evicts-prior-proof"})]
