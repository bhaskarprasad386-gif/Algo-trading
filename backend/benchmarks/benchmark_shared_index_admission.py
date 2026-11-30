"""Measure durable Shared Index admission throughput and lock contention.

This benchmark exercises the real SharedIndexObservationJournal.admit path.
It reports measurements only; it deliberately enforces no machine-dependent
throughput or latency threshold.
"""

from __future__ import annotations

import argparse
import multiprocessing
import tempfile
import time
from pathlib import Path
from time import time_ns


def percentile_for(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * fraction))
    return ordered[index]


def _worker(
    path: str,
    worker_id: int,
    events: int,
    start_event,
    results,
) -> None:
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

    instrument = InstrumentKey("NFO", "DERIVATIVES", "424242")
    symbol = "NIFTY26DEC25000CE"
    sample_every = max(1, events // 10000)
    latency_samples: list[float] = []
    phase_samples: dict[str, list[float]] = {
        "lock_wait": [], "sequence_ledger": [],
        "event_operation": [], "event_shard_write": [],
    }
    def record_phase(name: str, milliseconds: float) -> None:
        samples = phase_samples.get(name)
        if samples is not None and len(samples) < 10000:
            samples.append(milliseconds)

    journal = SharedIndexObservationJournal(path, profile_callback=record_phase)
    accepted = 0
    started = time.perf_counter()
    try:
        start_event.wait()
        timestamp_base = time_ns() + worker_id * events
        for index in range(events):
            record = MarketDataRecord(
                instrument=instrument,
                symbol=symbol,
                instrument_type=InstrumentType.EQUITY,
                timestamp_ns=timestamp_base + index,
                ltp=100.0 + (index % 100) / 100.0,
                provider_session_id=f"benchmark-worker-{worker_id}",
                provider_sequence_number=index + 1,
            )
            callback_started = time.perf_counter()
            if not journal.admit(record):
                raise RuntimeError("journal rejected a unique benchmark observation")
            accepted += 1
            if index % sample_every == 0:
                latency_samples.append((time.perf_counter() - callback_started) * 1000.0)
        elapsed = time.perf_counter() - started
        snapshot = journal.snapshot()
        ordered = sorted(latency_samples)
        def percentile(fraction: float) -> float:
            if not ordered:
                return 0.0
            index = min(len(ordered) - 1, int((len(ordered) - 1) * fraction))
            return ordered[index]

        results.put({
            "worker": worker_id,
            "phase_latency": {
                name: {
                    "samples": len(values),
                    "p95_ms": percentile_for(values, 0.95),
                    "p99_ms": percentile_for(values, 0.99),
                }
                for name, values in phase_samples.items()
            },
            "accepted": accepted,
            "elapsed_seconds": elapsed,
            "latency_p50_ms": percentile(0.50),
            "latency_p95_ms": percentile(0.95),
            "latency_p99_ms": percentile(0.99),
            "writer_failed": snapshot["writer"].get("writer_failed", False),
        })
    finally:
        journal.close()


def _run_scenario(events_per_worker: int, workers: int) -> None:
    context = multiprocessing.get_context("spawn")
    with tempfile.TemporaryDirectory(prefix="shared-index-admission-") as tmp:
        database_path = str(Path(tmp) / "shared-index.sqlite3")
        start_event = context.Event()
        results = context.Queue()
        processes = [
            context.Process(
                target=_worker,
                args=(database_path, worker_id, events_per_worker, start_event, results),
            )
            for worker_id in range(workers)
        ]

        for process in processes:
            process.start()
        wall_started = time.perf_counter()
        start_event.set()
        for process in processes:
            process.join()
        wall_elapsed = time.perf_counter() - wall_started

        failures = [
            {"pid": process.pid, "exitcode": process.exitcode}
            for process in processes
            if process.exitcode != 0
        ]
        if failures:
            raise RuntimeError(f"benchmark workers failed: {failures}")

        worker_results = [results.get(timeout=30) for _ in processes]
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
        expected = events_per_worker * workers
        print(f"workers={workers}")
        print(f"events={accepted}")
        print(f"durable_replay_events={durable_count}")
        print(f"wall_seconds={wall_elapsed:.6f}")
        print(f"events_per_second={accepted / wall_elapsed:.2f}")
        print(f"worker_latency_p95_max_ms={max(worker_p95, default=0.0):.4f}")
        print(f"worker_latency_p99_max_ms={max(worker_p99, default=0.0):.4f}")
        for phase in ("lock_wait", "sequence_ledger", "event_operation", "event_shard_write"):
            rows = [item["phase_latency"][phase] for item in worker_results]
            print(f"{phase}_samples={sum(row['samples'] for row in rows)}")
            print(f"{phase}_p95_worker_max_ms={max((row['p95_ms'] for row in rows), default=0.0):.4f}")
            print(f"{phase}_p99_worker_max_ms={max((row['p99_ms'] for row in rows), default=0.0):.4f}")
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
    args = parser.parse_args()
    if args.events_per_worker < 1:
        raise SystemExit("events-per-worker must be positive")
    try:
        worker_counts = [int(value) for value in args.workers.split(",")]
    except ValueError as exc:
        raise SystemExit("workers must be comma-separated positive integers") from exc
    if not worker_counts or any(value < 1 or value > 32 for value in worker_counts):
        raise SystemExit("workers must contain values between 1 and 32")

    print(f"events_per_worker={args.events_per_worker}")
    print(f"worker_scenarios={','.join(map(str, worker_counts))}")
    for workers in worker_counts:
        _run_scenario(args.events_per_worker, workers)


if __name__ == "__main__":
    main()
