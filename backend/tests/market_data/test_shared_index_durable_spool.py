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
        assert spool.snapshot()["durability"] == "fsync_per_append"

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
