"""Measure durable Shared Index admission throughput and lock contention.

This benchmark exercises the real SharedIndexObservationJournal.admit path.
It reports measurements only; it deliberately enforces no machine-dependent
throughput or latency threshold.
"""

from __future__ import annotations

import argparse
from math import ceil, isfinite
import multiprocessing
import tempfile
import time
from pathlib import Path
from time import time_ns


def percentile_for(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, ceil(len(ordered) * fraction) - 1))
    return ordered[index]


def _worker(
    path: str,
    worker_id: int,
    events: int,
    producer_threads: int,
    start_event,
    results,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Lock

    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

    instrument = InstrumentKey("NFO", "DERIVATIVES", "424242")
    symbol = "NIFTY26DEC25000CE"
    sample_every = max(1, events // 10000)
    latency_samples: list[float] = []
    phase_samples: dict[str, list[float]] = {
        "lock_wait": [], "sequence_ledger": [],
        "event_operation": [], "event_shard_write": [], "lock_hold": [],
    }
    sample_lock = Lock()

    def record_phase(name: str, milliseconds: float) -> None:
        with sample_lock:
            samples = phase_samples.get(name)
            if samples is not None and len(samples) < 10000:
                samples.append(milliseconds)

    journal = SharedIndexObservationJournal(
        path,
        admission_batch_size=64,
        admission_batch_wait_seconds=0.0005,
        profile_callback=record_phase,
    )
    counts = [
        events // producer_threads + (1 if producer_id < events % producer_threads else 0)
        for producer_id in range(producer_threads)
    ]
    offsets = []
    offset = 0
    for count in counts:
        offsets.append(offset)
        offset += count

    def produce(producer_id: int) -> int:
        count = counts[producer_id]
        timestamp_base = time_ns() + worker_id * events + offsets[producer_id]
        accepted = 0
        local_samples = []
        start_event.wait()
        for index in range(count):
            record = MarketDataRecord(
                instrument=instrument,
                symbol=symbol,
                instrument_type=InstrumentType.EQUITY,
                timestamp_ns=timestamp_base + index,
                ltp=100.0 + (index % 100) / 100.0,
                provider_session_id=f"benchmark-worker-{worker_id}-producer-{producer_id}",
                provider_sequence_number=index + 1,
            )
            callback_started = time.perf_counter()
            if not journal.admit(record):
                raise RuntimeError("journal rejected a unique benchmark observation")
            accepted += 1
            if index % sample_every == 0:
                local_samples.append((time.perf_counter() - callback_started) * 1000.0)
        with sample_lock:
            latency_samples.extend(local_samples)
        return accepted

    started = time.perf_counter()
    try:
        with ThreadPoolExecutor(max_workers=producer_threads) as executor:
            accepted = sum(executor.map(produce, range(producer_threads)))
        elapsed = time.perf_counter() - started
        snapshot = journal.snapshot()
        ordered = sorted(latency_samples)

        def percentile(fraction: float) -> float:
            if not ordered:
                return 0.0
            index = min(len(ordered) - 1, max(0, ceil(len(ordered) * fraction) - 1))
            return ordered[index]

        results.put({
            "worker": worker_id,
            "producer_threads": producer_threads,
            "phase_latency": {
                name: {
                    "samples": len(values),
                    "p95_ms": percentile_for(values, 0.95),
                    "p99_ms": percentile_for(values, 0.99),
                    "p999_ms": percentile_for(values, 0.999),
                }
                for name, values in phase_samples.items()
            },
            "admission": snapshot["admission"],
            "accepted": accepted,
            "elapsed_seconds": elapsed,
            "latency_p50_ms": percentile(0.50),
            "latency_p95_ms": percentile(0.95),
            "latency_p99_ms": percentile(0.99),
            "latency_p999_ms": percentile(0.999),
            "writer_failed": snapshot["admission"].get("writer_failed", False),
        })
    finally:
        journal.close()


def _terminate_and_reap(processes, grace_seconds: float = 5.0) -> list[int | None]:
    """Best-effort bounded TERM/KILL cleanup; return PIDs that remain alive."""
    for process in processes:
        try:
            if process.is_alive():
                process.terminate()
        except ProcessLookupError:
            # The worker exited between is_alive() and terminate().
            pass

    for process in processes:
        process.join(timeout=grace_seconds)

    for process in processes:
        try:
            if process.is_alive():
                process.kill()
        except ProcessLookupError:
            # The worker exited between is_alive() and kill().
            pass

    survivors = []
    for process in processes:
        process.join(timeout=grace_seconds)
        if process.is_alive():
            survivors.append(process.pid)
    return survivors


def _close_results_queue(results) -> None:
    """Close the parent queue endpoint without waiting on a producer thread."""
    results.cancel_join_thread()
    results.close()


def _start_processes_or_cleanup(processes, start_event, results):
    """Start workers atomically from the caller's perspective.

    If any spawn fails, release workers already waiting at the start gate,
    reap them, and close the queue before propagating the original failure.
    """
    started_processes = []
    try:
        for process in processes:
            process.start()
            started_processes.append(process)
    except BaseException as startup_error:
        # A partial spawn must not strand already-started workers waiting
        # on the shared start gate.
        start_event.set()
        survivors = _terminate_and_reap(started_processes)
        _close_results_queue(results)
        if survivors:
            raise RuntimeError(
                "worker startup failed and processes could not be reaped: "
                f"{survivors}"
            ) from startup_error
        raise
    return started_processes


def _collect_worker_results(results, worker_count: int, timeout_seconds: float = 30.0):
    """Collect exactly one result per exited worker and always close the queue."""
    try:
        return [results.get(timeout=timeout_seconds) for _ in range(worker_count)]
    finally:
        _close_results_queue(results)


def _run_scenario(
    events_per_worker: int,
    workers: int,
    producer_threads: int,
    worker_timeout_seconds: float,
) -> None:
    context = multiprocessing.get_context("spawn")
    with tempfile.TemporaryDirectory(prefix="shared-index-admission-") as tmp:
        database_path = str(Path(tmp) / "shared-index.sqlite3")
        start_event = context.Event()
        results = context.Queue()
        processes = [
            context.Process(
                target=_worker,
                args=(database_path, worker_id, events_per_worker, producer_threads, start_event, results),
            )
            for worker_id in range(workers)
        ]

        _start_processes_or_cleanup(processes, start_event, results)

        wall_started = time.perf_counter()
        start_event.set()
        deadline = wall_started + worker_timeout_seconds
        timed_out = []
        for process in processes:
            process.join(timeout=max(0.0, deadline - time.perf_counter()))
            if process.is_alive():
                timed_out.append(process.pid)

        if timed_out:
            # A benchmark must not leave orphaned writer processes or hang
            # indefinitely when SQLite/filesystem contention stalls a worker.
            survivors = _terminate_and_reap(processes)
            _close_results_queue(results)
            raise TimeoutError(
                "admission benchmark worker deadline exceeded; "
                f"timed_out_pids={timed_out}, unreaped_pids={survivors}"
            )

        wall_elapsed = time.perf_counter() - wall_started
        failures = [
            {"pid": process.pid, "exitcode": process.exitcode}
            for process in processes
            if process.exitcode != 0
        ]
        if failures:
            _close_results_queue(results)
            raise RuntimeError(f"benchmark workers failed: {failures}")

        worker_results = _collect_worker_results(results, len(processes))
        from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

        verifier = SharedIndexObservationJournal(database_path)
        try:
            durable_count = 0
            cursor = 0
            while True:
                page = verifier.replay_arrivals_page(
                    instrument="NFO:DERIVATIVES:424242",
                    after_sequence=cursor,
                    limit=10000,
                )
                if not page["events"]:
                    break
                durable_count += len(page["events"])
                next_cursor = page["next_cursor"]
                if next_cursor is None or next_cursor <= cursor:
                    raise RuntimeError("arrival replay cursor failed to advance")
                cursor = next_cursor
        finally:
            verifier.close()

        accepted = sum(item["accepted"] for item in worker_results)
        worker_p95 = [item["latency_p95_ms"] for item in worker_results]
        worker_p99 = [item["latency_p99_ms"] for item in worker_results]
        worker_p999 = [item["latency_p999_ms"] for item in worker_results]
        expected = events_per_worker * workers
        print(f"workers={workers}")
        print(f"producer_threads_per_worker={producer_threads}")
        print(f"events={accepted}")
        print(f"durable_replay_events={durable_count}")
        print(f"wall_seconds={wall_elapsed:.6f}")
        print(f"events_per_second={accepted / wall_elapsed:.2f}")
        print(f"worker_latency_p95_max_ms={max(worker_p95, default=0.0):.4f}")
        print(f"worker_latency_p99_max_ms={max(worker_p99, default=0.0):.4f}")
        print(f"worker_latency_p999_max_ms={max(worker_p999, default=0.0):.4f}")
        batch_sizes = [item["admission"].get("max_batch_size", 0) for item in worker_results]
        print(f"max_observed_batch_size={max(batch_sizes, default=0)}")
        admission_batches = sum(item["admission"].get("batches", 0) for item in worker_results)
        print(f"admission_batches={admission_batches}")
        for phase in ("lock_wait", "sequence_ledger", "event_operation", "event_shard_write", "lock_hold"):
            rows = [item["phase_latency"][phase] for item in worker_results]
            print(f"{phase}_samples={sum(row['samples'] for row in rows)}")
            print(f"{phase}_p95_worker_max_ms={max((row['p95_ms'] for row in rows), default=0.0):.4f}")
            print(f"{phase}_p99_worker_max_ms={max((row['p99_ms'] for row in rows), default=0.0):.4f}")
            print(f"{phase}_p999_worker_max_ms={max((row['p999_ms'] for row in rows), default=0.0):.4f}")
        sample_every = max(1, events_per_worker // 10000)
        samples_per_worker = (events_per_worker + sample_every - 1) // sample_every
        print(f"latency_sample_count={samples_per_worker * workers}")
        if accepted != expected:
            raise RuntimeError(f"event count mismatch: expected {expected}, got {accepted}")
        if durable_count != expected:
            raise RuntimeError(f"durable replay count mismatch: expected {expected}, got {durable_count}")
        if any(item["writer_failed"] for item in worker_results):
            raise RuntimeError("a journal writer reported failure")
        print("scenario_result=PASS")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events-per-worker", type=int, default=100000)
    parser.add_argument("--workers", default="1,2,4")
    parser.add_argument("--producer-threads", type=int, default=3)
    parser.add_argument("--worker-timeout-seconds", type=float, default=900.0)
    args = parser.parse_args()
    if args.events_per_worker < 1:
        raise SystemExit("events-per-worker must be positive")
    try:
        worker_counts = [int(value) for value in args.workers.split(",")]
    except ValueError as exc:
        raise SystemExit("workers must be comma-separated positive integers") from exc
    if not worker_counts or any(value < 1 or value > 32 for value in worker_counts):
        raise SystemExit("workers must contain values between 1 and 32")
    if args.producer_threads < 1 or args.producer_threads > 32:
        raise SystemExit("producer-threads must be between 1 and 32")
    if not isfinite(args.worker_timeout_seconds) or args.worker_timeout_seconds <= 0:
        raise SystemExit("worker-timeout-seconds must be finite and positive")

    print(f"events_per_worker={args.events_per_worker}")
    print(f"producer_threads_per_worker={args.producer_threads}")
    print(f"worker_scenarios={','.join(map(str, worker_counts))}")
    for workers in worker_counts:
        _run_scenario(
            args.events_per_worker, workers, args.producer_threads,
            args.worker_timeout_seconds,
        )


if __name__ == "__main__":
    main()
