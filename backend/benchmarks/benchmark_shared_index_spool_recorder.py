"""Measure live-state callback latency with fsynced spool + background SQLite recorder.

This benchmark models the existing Spot / Options / Futures lanes as three
concurrent producers. It is a correctness and comparative latency harness,
not a production VPS capacity guarantee.
"""
from __future__ import annotations

import argparse
import json
import statistics
import tempfile
import time
from pathlib import Path
from threading import Thread

from app.market_data.contracts import (
    InstrumentKey, InstrumentType, MarketDataRecord, OptionType,
)
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder


def percentile(values: list[int], fraction: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    index = min(len(ordered) - 1, max(0, int((len(ordered) - 1) * fraction)))
    return ordered[index] / 1_000_000.0


def make_record(lane: str, token: str, timestamp_ns: int) -> MarketDataRecord:
    if lane == "spot":
        return MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", token),
            symbol="NIFTY", instrument_type=InstrumentType.INDEX,
            timestamp_ns=timestamp_ns, ltp=25000.0, underlying="NIFTY",
        )
    if lane == "options":
        return MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", token),
            symbol="NIFTY26DEC25000CE", instrument_type=InstrumentType.OPTION,
            timestamp_ns=timestamp_ns, ltp=125.0, oi=1000, volume=500,
            underlying="NIFTY", expiry="2026-12-31", strike=25000.0,
            option_type=OptionType.CALL, lot_size=65,
        )
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", token),
        symbol="NIFTY-FUT", instrument_type=InstrumentType.FUTURE,
        timestamp_ns=timestamp_ns, ltp=25010.0, oi=2000, volume=900,
        underlying="NIFTY", expiry="2026-12-31", lot_size=65,
    )


def run(events_per_lane: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="shared-index-spool-bench-") as directory:
        root = Path(directory)
        journal = SharedIndexObservationJournal(
            str(root / "observations.sqlite3"),
            spool_path=str(root / "observations.spool"),
            spool_max_bytes=512 * 1024 * 1024,
            spool_checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
        )
        journal.start()
        state = SharedIndexMarketDataState(admit=journal.admit)
        latencies: list[list[int]] = [[], [], []]
        errors: list[str] = []
        barrier = __import__("threading").Barrier(3)
        lanes = ("spot", "options", "futures")
        tokens = ("NIFTY-SPOT", "NIFTY-OPT", "NIFTY-FUT")
        started = time.perf_counter()

        def producer(lane_index: int) -> None:
            lane = lanes[lane_index]
            token = tokens[lane_index]
            barrier.wait()
            last_timestamp = 0
            for _ in range(events_per_lane):
                timestamp = max(time.time_ns(), last_timestamp + 1)
                last_timestamp = timestamp
                record = make_record(lane, token, timestamp)
                tick_started = time.perf_counter_ns()
                try:
                    if not state.on_record(record):
                        errors.append(f"{lane}: state rejected accepted benchmark event")
                        return
                except Exception as exc:
                    errors.append(f"{lane}: {type(exc).__name__}: {exc}")
                    return
                latencies[lane_index].append(time.perf_counter_ns() - tick_started)

        workers = [Thread(target=producer, args=(index,)) for index in range(3)]
        try:
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join()
            live_elapsed = time.perf_counter() - started
            if errors:
                raise RuntimeError("; ".join(errors))
            total = events_per_lane * 3
            deadline = time.monotonic() + 120.0
            while time.monotonic() < deadline:
                recorder = journal.snapshot()["recorder"]
                committed = recorder["sqlite_committed"] + recorder["sqlite_duplicates"]
                if committed >= total:
                    break
                if recorder["failed"]:
                    raise RuntimeError(f"background recorder failed: {recorder['error']}")
                time.sleep(0.01)
            recorder = journal.snapshot()["recorder"]
            committed = recorder["sqlite_committed"] + recorder["sqlite_duplicates"]
            if committed != total:
                raise RuntimeError(f"reconciliation mismatch: {committed}/{total}")
            elapsed = time.perf_counter() - started
            all_latencies = [value for lane_values in latencies for value in lane_values]
            return {
                "result": "PASS",
                "events_per_lane": events_per_lane,
                "lanes": 3,
                "accepted_events": state.snapshot()["accepted_ticks"],
                "sqlite_committed": recorder["sqlite_committed"],
                "sqlite_duplicates": recorder["sqlite_duplicates"],
                "reconciled_events": committed,
                "elapsed_seconds": round(elapsed, 6),
                "live_state_events_per_second": round(total / elapsed, 2),
                "producer_elapsed_seconds": round(live_elapsed, 6),
                "recorder_drain_elapsed_seconds": round(max(0.0, elapsed - live_elapsed), 6),
                "producer_events_per_second": round(total / live_elapsed, 2),
                "lane_callback_latency_ms": {
                    lane: {
                        "p50": round(percentile(latencies[index], 0.50), 4),
                        "p95": round(percentile(latencies[index], 0.95), 4),
                        "p99": round(percentile(latencies[index], 0.99), 4),
                        "max": round(max(latencies[index], default=0) / 1_000_000.0, 4),
                    }
                    for index, lane in enumerate(lanes)
                },
                "live_callback_latency_ms": {
                    "p50": round(percentile(all_latencies, 0.50), 4),
                    "p95": round(percentile(all_latencies, 0.95), 4),
                    "p99": round(percentile(all_latencies, 0.99), 4),
                    "max": round(max(all_latencies, default=0) / 1_000_000.0, 4),
                },
                "recorder": recorder,
                "state": state.snapshot(),
            }
        finally:
            journal.close(timeout=15.0)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events-per-lane", type=int, default=3000)
    args = parser.parse_args()
    if args.events_per_lane < 1:
        parser.error("--events-per-lane must be positive")
    print(json.dumps(run(args.events_per_lane), sort_keys=True))


if __name__ == "__main__":
    main()
