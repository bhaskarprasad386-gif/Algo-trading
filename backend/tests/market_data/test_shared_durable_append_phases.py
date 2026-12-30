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


def test_ipc_pressure_adapts_only_next_group_and_preserves_headroom():
    from app.market_data.shared_index_recorder_process import (
        _IPCCollectionPressure, _ipc_collection_exit, _ipc_dispatch_deadline,
        IPC_PRESSURE_ENTER_NS, IPC_PRESSURE_EXIT_NS, IPC_PRESSURE_EXIT_GROUPS,
    )
    policy = _IPCCollectionPressure()
    oldest = {"enqueued_ns": 10_000_000_000, "deadline": 10.100}
    assert policy.window == .002
    policy.observe(IPC_PRESSURE_ENTER_NS)
    assert policy.active and policy.window == .008
    assert _ipc_dispatch_deadline(oldest, policy.window) == pytest.approx(10.008)
    assert _ipc_collection_exit(1, 16, False, 10.003, oldest, policy.window) is None
    assert _ipc_collection_exit(16, 16, False, 10.001, oldest, policy.window) == "ready"
    assert _ipc_collection_exit(1, 16, False, 10.009, oldest, policy.window) == "window_elapsed"
    tight = {"enqueued_ns": 10_000_000_000, "deadline": 10.003}
    assert _ipc_dispatch_deadline(tight, policy.window) < 10
    assert _ipc_collection_exit(1, 16, False, 10., tight, policy.window) == "deadline_headroom"
    for _ in range(IPC_PRESSURE_EXIT_GROUPS - 1):
        policy.observe(IPC_PRESSURE_EXIT_NS)
        assert policy.active
    policy.observe(IPC_PRESSURE_EXIT_NS + 1)
    assert policy.fast_groups == 0
    for _ in range(IPC_PRESSURE_EXIT_GROUPS):
        policy.observe(IPC_PRESSURE_EXIT_NS)
    assert not policy.active and policy.window == .002
    assert oldest["deadline"] == 10.100


def test_embedded_core_key_group_does_not_wait_for_unavailable_option_lane():
    from app.market_data.shared_index_spool_recorder import _embedded_append_ready
    def row(kind, token):
        return {"record_payload": {"instrument_type": kind, "exchange": "NSE",
                                   "segment": kind, "token": token}}
    core = [row("index", "a"), row("index", "b"), row("future", "c"), row("future", "d")]
    assert _embedded_append_ready(core, 16)
    assert not _embedded_append_ready(core[:3], 16)
    assert not _embedded_append_ready([*core[:3], core[2]], 16)
    assert not _embedded_append_ready([*core[:3], row("option", "d")], 16)
    assert not _embedded_append_ready([row("option", str(i)) for i in range(11)], 16)
    assert not _embedded_append_ready([row("option", str(i)) for i in range(12)], 16)
    assert not _embedded_append_ready([row("option", str(i)) for i in range(15)], 16)
    assert not _embedded_append_ready([row("option", "same") for _ in range(12)], 16)
    assert _embedded_append_ready([row("option", str(i)) for i in range(16)], 16)


def test_ipc_ready_target_only_shortens_synchronous_full_lane(tmp_path):
    from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
    from benchmarks.benchmark_shared_index_production_paced import record
    proxy = SharedIndexRecorderProcess(str(tmp_path / "journal.sqlite3"),
                                       spool_path=str(tmp_path / "journal.spool"))
    try:
        with proxy._condition:
            for i in range(12):
                proxy._pending.append({"records": (record("options", i),), "synchronous": True})
            proxy._pending_records = 12
            assert proxy._effective_ready_target_locked() == 16
            proxy._pending[0]["synchronous"] = False
            assert proxy._effective_ready_target_locked() == 16
            proxy._pending.clear()
            proxy._pending_records = 0
            for lane in ("spot", "futures"):
                for i in range(2):
                    proxy._pending.append({"records": (record(lane, i),), "synchronous": True})
            proxy._pending_records = 4
            assert proxy._effective_ready_target_locked() == 4
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


@pytest.mark.parametrize("segmented", [False, True])
def test_actual_fsync_stall_counters_are_exact_and_do_not_change_durable_extent(tmp_path, monkeypatch, segmented):
    import app.market_data.shared_index_durable_spool as legacy
    import app.market_data.shared_index_segmented_spool as segments
    spool = (segments.SharedIndexSegmentedSpool if segmented else legacy.SharedIndexDurableSpool)(
        tmp_path / "stall.spool")
    try:
        module = segments if segmented else legacy
        clock = [0]
        durations = iter((25_000_000, 30_000_000, 150_000_000, 251_000_000, 500_000_000, 501_000_000))
        real_fsync = module.os.fsync
        def measured_fsync(fd):
            real_fsync(fd)
            clock[0] += next(durations)
        # Simulated clock duration, real fsync and real durable append.
        with monkeypatch.context() as patch:
            patch.setattr(module, "monotonic_ns", lambda: clock[0])
            patch.setattr(module.os, "fsync", measured_fsync)
            for n in range(6):
                spool.append_many([{"n": n}])
        sample = spool.snapshot()
        assert sample["fsync_count"] == 6
        assert sample["fsync_over_25ms_count"] == 5
        assert sample["fsync_over_100ms_count"] == 4
        assert sample["fsync_over_250ms_count"] == 3
        assert sample["fsync_over_500ms_count"] == 1
        assert sample["fsync_max_ns"] == 501_000_000
        assert [row["n"] for _, row in spool.replay()] == list(range(6))
    finally:
        spool.close()


def test_pressured_mixed_synchronous_cohort_keeps_ready_target_and_core_only_release():
    from app.market_data.shared_index_spool_recorder import _embedded_append_ready

    def row(kind, token):
        return {"record_payload": {"instrument_type": kind, "exchange": "NSE",
                                   "segment": kind, "token": token}}

    core = [row("index", "a"), row("index", "b"), row("future", "c"), row("future", "d")]
    options = [row("option", str(i)) for i in range(32)]
    assert _embedded_append_ready(core, 16, pressured=True)
    assert _embedded_append_ready(core + options[:1], 16)
    assert not _embedded_append_ready(core + options[:1], 16, pressured=True)
    assert not _embedded_append_ready(core + options[:11], 16, pressured=True)
    assert _embedded_append_ready(core + options[:12], 16, pressured=True)
    assert _embedded_append_ready(options, 16, pressured=True)
    # Neither 16 nor the asynchronous 32-record target splits a mixed
    # synchronous cohort under pressure. Core-only and a full options
    # cohort retain early release, and the absolute window stays unchanged.
    assert not _embedded_append_ready(core + options[:12], 36, pressured=True)
    assert not _embedded_append_ready(core + options[:28], 36, pressured=True)
    assert not _embedded_append_ready(core + options[:31], 36, pressured=True)
    assert _embedded_append_ready(core + options, 36, pressured=True)
    assert _embedded_append_ready(core, 36, pressured=True)
    assert _embedded_append_ready(options, 36, pressured=True)
    # Capacity smaller than the normal target still provides immediate release.
    assert _embedded_append_ready(core + options[:1], 5, pressured=True)


def test_ipc_pressured_mixed_synchronous_cohort_keeps_bounded_target(tmp_path):
    from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
    from benchmarks.benchmark_shared_index_production_paced import record

    proxy = SharedIndexRecorderProcess(str(tmp_path / "journal.sqlite3"),
                                       spool_path=str(tmp_path / "journal.spool"))
    try:
        with proxy._condition:
            core = [record("spot", i) for i in range(2)] + [record("futures", i) for i in range(2)]
            for item in core:
                proxy._pending.append({"records": (item,), "synchronous": True})
            proxy._pending_records = len(core)
            proxy._collection_pressure.observe(5_000_000)
            assert proxy._effective_ready_target_locked() == 4
            proxy._pending.append({"records": (record("options", 1),), "synchronous": True})
            proxy._pending_records += 1
            # Match the embedded collector's bounded 36-record mixed
            # cohort under storage pressure. The IPC window is unchanged.
            assert proxy._effective_ready_target_locked() == 36
            assert proxy._effective_collection_window_locked() == .002
            for token in range(2, 13):
                proxy._pending.append({"records": (record("options", token),), "synchronous": True})
                proxy._pending_records += 1
            assert proxy._pending_records == 16
            assert proxy._effective_ready_target_locked() == 36
            for token in range(13, 29):
                proxy._pending.append({"records": (record("options", token),), "synchronous": True})
                proxy._pending_records += 1
            assert proxy._pending_records == 32
            assert proxy._effective_ready_target_locked() == 36
            for token in range(29, 33):
                proxy._pending.append({"records": (record("options", token),), "synchronous": True})
                proxy._pending_records += 1
            assert proxy._pending_records == 36
            assert proxy._effective_ready_target_locked() == 36
            proxy._pending.clear()
            proxy._pending_records = 0
    finally:
        proxy.close()


@pytest.mark.parametrize("increments,expected,settled", [
    ([0, 50000, 0, 0, 0], 5, True),
    ([25000] * 30, 30, False),
    ([None], 1, False),
])
def test_runner_setup_is_bounded_and_never_rejects_busy_host(monkeypatch, increments, expected, settled):
    from benchmarks import benchmark_shared_index_production_paced as paced
    from itertools import accumulate
    samples = iter([0] + list(accumulate(increments)))
    def pressure():
        total = next(samples)
        return {"io": None if total is None else {"total_us": total}}
    monkeypatch.setattr(paced, "host_pressure_evidence", pressure)
    monkeypatch.setattr(paced, "sleep", lambda seconds: None)
    evidence = paced.settle_runner_setup()
    assert evidence["samples"] == expected
    assert evidence["settled"] is settled



def test_segmented_fsync_timing_excludes_metrics_lock_delay(tmp_path, monkeypatch):
    import app.market_data.shared_index_segmented_spool as segments
    spool = segments.SharedIndexSegmentedSpool(tmp_path / "physical.spool")
    try:
        clock = [0]
        real_fsync = segments.os.fsync
        observe = spool._observe_locked

        def measured_fsync(fd):
            real_fsync(fd)
            clock[0] += 499_000_000

        def delayed_observe(phase, started, **kwargs):
            if phase == "fsync":
                # Simulate a delay between syscall completion and obtaining
                # the read/metrics lock, not additional physical I/O.
                clock[0] += 100_000_000
            return observe(phase, started, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(segments, "monotonic_ns", lambda: clock[0])
            patch.setattr(segments.os, "fsync", measured_fsync)
            patch.setattr(spool, "_observe_locked", delayed_observe)
            spool.append_many([{"n": 1}])
        sample = spool.snapshot()
        assert sample["fsync_max_ns"] == 499_000_000
        assert sample["fsync_over_500ms_count"] == 0
        assert [row["n"] for _, row in spool.replay()] == [1]
    finally:
        spool.close()


def test_overdue_checkpoint_blocks_further_batch_expansion(tmp_path):
    from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "spool.log"),
        lambda batch: tuple(True for _ in batch),
        checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
        checkpoint_max_frames=SharedIndexSpoolRecorder.DEFAULT_CHECKPOINT_MAX_FRAMES,
    )
    try:
        with recorder._lock:
            recorder._previous_commit_full = True
            recorder._checkpoint_dirty_frames = SharedIndexSpoolRecorder.DEFAULT_CHECKPOINT_MAX_FRAMES + 100
            assert recorder._effective_commit_limit_locked() == 1
    finally:
        recorder.close()


def test_historical_catalog_payload_json_canonical_with_sorted_inner_payload():
    from app.backtesting.historical_catalog import HistoricalCatalog

    unsorted_inner = {"volume": 1000, "ltp": 100.5, "oi": 50000}
    sorted_inner = {k: unsorted_inner[k] for k in sorted(unsorted_inner)}
    base = {key: 1 for key in HistoricalCatalog._JOURNAL_RECORD_KEYS}
    payload_unsorted = {**base, "payload": unsorted_inner}
    payload_sorted = {**base, "payload": sorted_inner}
    assert HistoricalCatalog._payload_json(payload_sorted) == HistoricalCatalog._payload_json(payload_unsorted)


def test_single_aged_frame_remains_durable_and_history_age_is_telemetry(tmp_path):
    from dataclasses import replace
    from time import time_ns
    from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder
    from benchmarks.benchmark_shared_index_production_paced import record

    committed = []
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "spool.log"),
        lambda batch: committed.extend(batch) or tuple(True for _ in batch),
        checkpoint_interval_seconds=.25, independent_checkpoint=True,
    )
    try:
        aged = replace(record("spot", 0), received_at_wall_ns=time_ns() - 800_000_000)
        recorder.append(aged)
        assert not committed
        recorder.start()
        recorder.close()
        assert len(committed) == 1
        assert recorder.snapshot()["historical_materialization_over_budget_count"] == 1
        assert recorder.snapshot()["commit_ingress_age_collection_shortened"] == 0
    finally:
        recorder.close()
