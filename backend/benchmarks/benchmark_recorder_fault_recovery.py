"""Isolated recorder crash/restart, CPU pressure and resource certification.

Synthetic records, temporary journal, two independent replay processes.
Only spawned benchmark children are deliberately crashed. Never run against
a production journal, live broker, external network or production service.
"""
from __future__ import annotations

import argparse
import gc
import json
import multiprocessing as mp
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import enumerate as threads
from time import monotonic, monotonic_ns, process_time_ns, sleep, time_ns
import tracemalloc

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess, _recorder_child
from app.market_data.shared_index_spool_recorder import SpoolRecorderError
from app.market_data.shared_index_process_snapshot import FeedProcessSnapshotPublisher
from app.market_data.shared_index_external_replay import ExternalFeedReplayReader, ExternalReplayUnavailable
from benchmarks.benchmark_shared_index_production_paced import _BenchmarkProjection, _external_worker


def crash_after_fsync(pipe, parent_pid, path, options, delay):
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

    original = SharedIndexObservationJournal.admit_spool_batch

    def append(self, records):
        result = original(self, records)
        if any(record.payload.get("benchmark_crash_after_fsync") is True for record in records):
            os._exit(77)  # deliberately no ACK after real fsync
        return result

    SharedIndexObservationJournal.admit_spool_batch = append
    _recorder_child(pipe, parent_pid, path, options, delay)


def cpu_pressure(stop, cpu_ns, lifetime_seconds):
    # Competing background work only; never raise priority above feed owner.
    try:
        os.nice(5)
    except OSError:
        pass
    started, deadline = process_time_ns(), monotonic() + lifetime_seconds
    while not stop.is_set() and monotonic() < deadline:
        sum(i * i for i in range(20000))
    cpu_ns.value = process_time_ns() - started


def wait_for(predicate, timeout=20.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return
        sleep(.025)
    assert predicate(), "timed out waiting for benchmark evidence"


def record(index, stamp, crash=False):
    return MarketDataRecord(
        InstrumentKey("NSE", "NSE", str(index % 52)), "SYNTHETIC",
        InstrumentType.INDEX, stamp + index, ltp=float(index + 100),
        underlying="NIFTY", payload={"benchmark_crash_after_fsync": crash},
    )


def fd_count():
    try:
        return len(os.listdir("/proc/self/fd"))
    except OSError:
        return None


def owner_threads():
    return [thread for thread in threads() if thread.name in {
        "shared-index-recorder-ipc", "shared-index-recorder-deadlines"}]


def resource_sample(proxy):
    gc.collect()
    current, _peak = tracemalloc.get_traced_memory()
    snapshot = proxy.recorder_snapshot()
    assert snapshot["ipc_worker_alive"] and snapshot["ipc_deadline_watchdog_alive"]
    assert len(owner_threads()) == 2
    recorder_children = [child for child in mp.active_children()
                         if child.name == "shared-index-durable-recorder"]
    assert len(recorder_children) == 1
    return {"generation": snapshot["process_generation"],
            "parent_python_live_bytes": current, "parent_fd_count": fd_count(),
            "recorder_threads": len(owner_threads()), "recorder_children": len(recorder_children)}


def run(cycles=8, normal_per_cycle=2000, hog_workers=2, *, segmented=False):
    ctx = mp.get_context("spawn")
    # Fixed finite scope even if a parent dies unexpectedly.
    stop = ctx.Event()
    hogs, consumers, progress, cpu_measurements = [], [], [], []
    started_ns = monotonic_ns()
    with TemporaryDirectory(prefix="recorder-fault-certification-") as directory:
        root = Path(directory)
        db = str(root / "journal.sqlite3")
        mailbox = str(root / "snapshot.json")
        checkpoint_dir = root / "checkpoints"
        checkpoint_dir.mkdir()
        proxy = SharedIndexRecorderProcess(
            db, spool_path=db + ".spool", external_replay_enabled=True,
            queue_capacity=10000, batch_size=250, flush_seconds=.25,
            spool_checkpoint_interval_seconds=.25, spool_segmented=segmented,
            spool_max_bytes=128 * 1024 * 1024, checkpoint_delay_ms=5,
            _child_target=crash_after_fsync,
        )
        publisher = FeedProcessSnapshotPublisher(_BenchmarkProjection(), mailbox,
                                                interval_seconds=.25, journal=proxy)
        index = confirmed = uncertain = 0
        stamp = time_ns() - 1_000_000
        recovery_ms, samples = [], []
        fault_receipts = 0
        tracemalloc.start()
        closed = False
        try:
            proxy.start()
            publisher.start()
            for _ in range(hog_workers):
                measure = ctx.Value("q", 0)
                child = ctx.Process(target=cpu_pressure, args=(stop, measure, 180))
                child.start()
                hogs.append(child)
                cpu_measurements.append(measure)
            for name, heavy in (("fast", False), ("cpu-heavy", True)):
                ready, counter, pauses = ctx.Event(), ctx.Value("q", 0), ctx.Value("q", 0)
                stats = ctx.Array("q", 4)
                child = ctx.Process(target=_external_worker, args=(
                    db, mailbox, str(checkpoint_dir), name, ready, stop, counter, heavy,
                    .15, pauses, .10, stats))
                child.start()
                consumers.append(child)
                progress.append(counter)
                assert ready.wait(15), "external replay worker did not start"
            for cycle in range(cycles):
                for offset in range(0, normal_per_cycle, 32):
                    n = min(normal_per_cycle-offset, 32)
                    batch = tuple(record(i, stamp) for i in range(index, index+n))
                    assert proxy.submit_batch_admission(batch).result(10) == (True, None)
                    confirmed += n
                    index += n
                # Crash after an entire group has been durably written, but
                # before its ACK. Never automatically resubmit this group.
                batch = tuple(record(i, stamp, crash=(i == index)) for i in range(index, index+8))
                ticket = proxy.submit_batch_admission(batch)
                try:
                    ticket.result(10)
                    raise AssertionError("crashed group returned a live ACK")
                except SpoolRecorderError:
                    fault_receipts += 1
                uncertain += 8
                index += 8
                state = proxy.recorder_snapshot()
                assert state["failed"] and state["ipc_acked"] == confirmed
                assert state["ipc_uncertain"] == uncertain
                assert proxy.try_external_replay_manifest() is None
                assert ticket.done() and state["ipc_pending"] == state["ipc_in_flight"] == 0
                old_io, old_watchdog = proxy._io, proxy._watchdog
                old_generation = state["process_generation"]
                start_ns = monotonic_ns()
                assert proxy.retry_spool_recorder()
                recovery_ms.append((monotonic_ns()-start_ns)/1e6)
                assert not old_io.is_alive() and not old_watchdog.is_alive()
                assert proxy.recorder_snapshot()["process_generation"] == old_generation + 1
                del old_io, old_watchdog, ticket, batch, state
                # Recovered committed prefix must catch up before another
                # fault; readers retain independent checkpoints across crashes.
                wait_for(lambda: all(counter.value == index for counter in progress))
                assert all(child.is_alive() for child in consumers)
                samples.append(resource_sample(proxy))

            # Verify global durable FIFO identities, not just record counts:
            # reservations can contain gaps after each process death.
            reader = ExternalFeedReplayReader(db, mailbox)
            cursor = seen = 0
            deadline = monotonic() + 30
            while seen < index:
                assert monotonic() < deadline, "durable exact replay deadline"
                try:
                    page = reader.page(after_sequence=cursor)
                except ExternalReplayUnavailable:
                    sleep(.025)
                    continue
                for observation in page.observations:
                    assert observation.record.ltp == float(seen + 100)
                    assert observation.record.instrument.token == str(seen % 52)
                    seen += 1
                cursor = page.next_sequence
                if not page.observations:
                    sleep(.025)
            assert seen == index
            manifest = proxy.try_external_replay_manifest()
            assert manifest and manifest["committed_sequence"] == cursor
            from app.market_data.shared_index_external_projection import read_projection_snapshot
            projection = read_projection_snapshot(checkpoint_dir / "cpu-heavy.sqlite3",
                                                  reducer_contract="synthetic-count-v1")
            assert projection and projection.sequence == cursor and projection.state == {"delivered": index}
            state = proxy.recorder_snapshot()
            assert state["ipc_recovery_successes"] == cycles
            assert state["ipc_recovery_failures"] == state["ipc_ack_timeouts"] == 0
            assert state["ipc_acked"] + state["ipc_uncertain"] == index

            # Compare steady-state after first restart, not cold imports.
            growth = max(s["parent_python_live_bytes"] for s in samples) - samples[0]["parent_python_live_bytes"]
            fd_values = [s["parent_fd_count"] for s in samples]
            fd_growth = max(fd_values) - fd_values[0] if all(v is not None for v in fd_values) else None
            assert growth <= 2 * 1024 * 1024, "parent Python allocation growth exceeds 2 MiB audit budget"
            assert fd_growth is None or fd_growth <= 2, "parent FD growth exceeds audit budget"
            assert publisher.stop()
            proxy.close()
            closed = True
            assert not owner_threads()
            assert not any(child.name == "shared-index-durable-recorder" for child in mp.active_children())
            report = {
                "cycles": cycles, "normal_events": confirmed, "uncertain_fsynced_events": uncertain,
                "durable_events": index, "faulted_receipts": fault_receipts,
                "external_delivered": [counter.value for counter in progress],
                "exact_global_durable_fifo": True, "ack_timeouts": state["ipc_ack_timeouts"],
                "recovery_ms_median": round(median(recovery_ms), 3),
                "recovery_ms_max": round(max(recovery_ms), 3),
                "recorder_watchdog_max_lateness_ms": round(state["ipc_watchdog_max_lateness_ns"]/1e6, 3),
                "resource_samples": samples, "parent_python_growth_bytes": growth,
                "parent_fd_growth": fd_growth, "remaining_recorder_threads": len(owner_threads()),
                "segmented_spool": segmented, "cpu_hog_processes": hog_workers,
                "cpu_affinity_cores": len(os.sched_getaffinity(0)),
            }
        finally:
            stop.set()
            for child in consumers + hogs:
                child.join(5)
                if child.is_alive():
                    child.kill()
                    child.join(5)
                child.close()
            publisher.stop()
            if not closed:
                try:
                    proxy.close()
                except SpoolRecorderError:
                    pass
            tracemalloc.stop()
    elapsed = max(1, monotonic_ns()-started_ns)
    report["competing_cpu_seconds"] = round(sum(m.value for m in cpu_measurements)/1e9, 3)
    report["elapsed_seconds"] = round(elapsed/1e9, 3)
    report["result"] = "PASS"
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycles", type=int, default=8)
    parser.add_argument("--normal-per-cycle", type=int, default=2000)
    parser.add_argument("--hog-workers", type=int, default=2)
    parser.add_argument("--segmented-spool", action="store_true")
    args = parser.parse_args()
    if not 2 <= args.cycles <= 20 or not 32 <= args.normal_per_cycle <= 10000 or not 0 <= args.hog_workers <= 4:
        parser.error("cycles 2..20, events 32..10000, hogs 0..4")
    if not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) < 2:
        parser.error("two available CPU affinity cores required")
    # Constrain only this benchmark and its spawned temporary children.
    os.sched_setaffinity(0, set(sorted(os.sched_getaffinity(0))[:2]))
    print(json.dumps(run(args.cycles, args.normal_per_cycle, args.hog_workers,
                         segmented=args.segmented_spool), sort_keys=True))
