"""The checkpoint worker must not fragment an already durable backlog."""
from threading import Event
from unittest.mock import patch

import pytest

from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder


def make_recorder(tmp_path, commit, segmented=False):
    return SharedIndexSpoolRecorder(
        str(tmp_path / "pressure.spool"), commit, hydrate_record=False,
        checkpoint_interval_seconds=.25, independent_checkpoint=True,
        segmented_spool=segmented, segment_bytes=4096,
    )


@pytest.mark.parametrize("segmented", [False, True])
def test_blocked_checkpoint_drains_full_ready_prefix_at_exact_debt_limit(tmp_path, segmented):
    batches = []
    release = Event()
    reached = Event()

    def commit(rows):
        batches.append([r["receive_identity_ns"] for r in rows])
        if batches[-1][-1] == 1023:
            reached.set()
        return (True,) * len(rows)

    recorder = make_recorder(tmp_path, commit, segmented)
    original_save = recorder._save_checkpoint

    def blocked(offset):
        if not release.wait(10):
            raise TimeoutError("test checkpoint release")
        original_save(offset)

    recorder._save_checkpoint = blocked
    try:
        for start in range(1, 1153, 64):
            recorder.spool.append_many([
                {"record": {}, "received_at_ns": i, "receive_identity_ns": i}
                for i in range(start, start + 64)
            ])
        recorder._storage_pressure_recent_locked = lambda: True
        recorder.start()
        assert reached.wait(5)
        assert [len(batch) for batch in batches] == [512, 511]
        assert recorder._load_checkpoint() == 0
        assert [i for batch in batches for i in batch] == list(range(1, 1024))
    finally:
        release.set()
        recorder.close()
    assert [i for batch in batches for i in batch] == list(range(1, 1153))
    assert recorder._load_checkpoint() == recorder._cursor


def test_compaction_defers_between_recent_appends_but_respects_hard_limit(tmp_path):
    recorder = make_recorder(tmp_path, lambda rows: ())
    try:
        recorder.COMPACTION_THRESHOLD_BYTES = 1
        recorder.spool.append({"id": 1})
        extent = recorder.spool.published_durable_bytes()
        with patch("app.market_data.shared_index_spool_recorder.monotonic", return_value=20.):
            recorder._last_durable_append_at = 19.99
            assert not recorder._legacy_compaction_due(extent)
            recorder._last_durable_append_at = 19.
            assert recorder._legacy_compaction_due(extent)
            recorder._last_durable_append_at = 19.99
            recorder.COMPACTION_PRESSURE_BYTES = extent
            assert recorder._legacy_compaction_due(extent)
    finally:
        recorder.close()
