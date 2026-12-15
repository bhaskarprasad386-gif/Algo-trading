"""Bounded coalescing and phase evidence without changing fsync admission."""
import pytest

from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool
from app.market_data.shared_index_recorder_process import (
    IPC_APPEND_COLLECTION_SECONDS, _ipc_collection_deadline,
)


def test_ipc_collection_deadline_is_anchored_and_capped_by_ack():
    oldest = {"enqueued_ns": 10_000_000_000, "deadline": 20.0}
    assert IPC_APPEND_COLLECTION_SECONDS == .002
    assert _ipc_collection_deadline(oldest) == pytest.approx(10.002)
    oldest["deadline"] = 10.001
    assert _ipc_collection_deadline(oldest) == pytest.approx(10.001)


def test_spool_phase_metrics_track_batch_not_individual_frames(tmp_path):
    path = tmp_path / "observations.spool"
    with SharedIndexDurableSpool(path) as spool:
        assert spool.append_many([]) == ()
        spool.append_many([{"n": 1}, {"n": 2}, {"n": 3}])
        spool.append_many([{"n": 4}])
        sample = spool.snapshot()
        for phase in ("encode", "append_lock_wait", "file_lock_wait", "write", "fsync"):
            assert sample[f"{phase}_count"] == 2
            assert 0 <= sample[f"{phase}_max_ns"] <= sample[f"{phase}_total_ns"]
            assert 0 <= sample[f"{phase}_cpu_max_ns"] <= sample[f"{phase}_cpu_total_ns"]
        assert [payload["n"] for _, payload in spool.replay()] == [1, 2, 3, 4]
    with SharedIndexDurableSpool(path) as reopened:
        assert [payload["n"] for _, payload in reopened.replay()] == [1, 2, 3, 4]


def test_failed_fsync_is_observable_but_never_publishes_new_extent(tmp_path, monkeypatch):
    import app.market_data.shared_index_durable_spool as module

    with SharedIndexDurableSpool(tmp_path / "observations.spool") as spool:
        spool.append({"n": 1})
        before = spool.published_durable_bytes()
        real_fsync = module.os.fsync
        calls = 0

        def fail_once(fd):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("injected append fsync failure")
            return real_fsync(fd)

        monkeypatch.setattr(module.os, "fsync", fail_once)
        with pytest.raises(OSError, match="injected append fsync failure"):
            spool.append({"n": 2})
        assert calls == 2  # failed append fsync and successful rollback fsync
        assert spool.published_durable_bytes() == before
        assert spool.snapshot()["fsync_count"] == 2
        assert [payload["n"] for _, payload in spool.replay()] == [1]
