"""Measure callback-to-state latency and three-lane isolation.

This benchmark drives the real bounded SharedIndexEventTransport, live state,
and durable journal. It intentionally has no machine-specific throughput gate;
it fails on dropped/rejected events, incomplete durable replay, or cross-lane
blocking when the options handler is deliberately stalled.
"""
from __future__ import annotations

import argparse
import json
import statistics
import tempfile
import time
from pathlib import Path
from threading import Event, Thread
from time import monotonic, monotonic_ns, time_ns

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_event_transport import SharedIndexEventTransport
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal


LANES = ("spot", "options", "futures")
TOKENS_PER_LANE = 16


def _record(lane: str, index: int, timestamp_ns: int) -> MarketDataRecord:
    token_index = index % TOKENS_PER_LANE
    if lane == "spot":
        token = f"NIFTY-SPOT-{token_index}"
        return MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", token), symbol="NIFTY",
            instrument_type=InstrumentType.INDEX, timestamp_ns=timestamp_ns,
            ltp=25000.0 + token_index, underlying="NIFTY",
        )
    if lane == "options":
        strike = 24000.0 + token_index * 50
        token = f"NIFTY-OPT-{token_index}"
        return MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", token),
            symbol=f"NIFTY26DEC{int(strike)}CE",
            instrument_type=InstrumentType.OPTION, timestamp_ns=timestamp_ns,
            ltp=125.0, oi=1000 + index, volume=500 + index,
            underlying="NIFTY", expiry="2026-12-31", strike=strike,
            option_type=OptionType.CALL, lot_size=65,
        )
    token = f"NIFTY-FUT-{token_index}"
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", token), symbol="NIFTY-FUT",
        instrument_type=InstrumentType.FUTURE, timestamp_ns=timestamp_ns,
        ltp=25010.0 + token_index, oi=2000 + index, volume=900 + index,
        underlying="NIFTY", expiry="2026-12-31", lot_size=65,
    )


def _wait_for(predicate, timeout: float = 30.0) -> bool:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return bool(predicate())


def _percentile_ms(values: list[int], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int((len(ordered) - 1) * fraction)))
    return ordered[index] / 1_000_000.0


def run(events_per_lane: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="shared-index-callback-bench-") as directory:
        root = Path(directory)
        journal = SharedIndexObservationJournal(
            str(root / "observations.sqlite3"),
            admission_batch_size=64,
            admission_batch_wait_seconds=0.001,
        )
        journal.start()
        state = SharedIndexMarketDataState(admit=journal.admit_with_sequence)
        option_entered, release_option = Event(), Event()
        option_probe_pending = Event()
        option_probe_pending.set()
        state_latencies: dict[str, list[int]] = {lane: [] for lane in LANES}
        errors: list[str] = []
        first_option = True

        def handle(event):
            nonlocal first_option
            lane = event.lane
            if lane == "options" and first_option:
                first_option = False
                option_entered.set()
                if not release_option.wait(30.0):
                    raise TimeoutError("benchmark options stall was not released")
            started_ns = monotonic_ns()
            if not state.on_record(event.record):
                raise RuntimeError(f"{lane}: live state rejected benchmark observation")
            state.take_admission_sequence(event.record)
            state_latencies[lane].append(monotonic_ns() - started_ns)
            return True

        transport = SharedIndexEventTransport(
            handle,
            capacity_per_lane=max(2048, events_per_lane * 2 + 64),
            partitions_per_lane=4,
        )
        transport.start()
        base_ns = time_ns()
        try:
            # Hold the options lane inside its first callback. Spot and futures
            # must still drain independently while options is blocked.
            if not transport.enqueue(_record("options", 0, base_ns)):
                raise RuntimeError("options isolation probe was not admitted")
            if not option_entered.wait(5.0):
                raise RuntimeError("options isolation probe did not enter handler")

            lane_started = monotonic()
            producer_errors: list[str] = []

            def produce(lane: str, start_index: int, count: int) -> None:
                try:
                    last_by_token: dict[int, int] = {}
                    for offset in range(count):
                        index = start_index + offset
                        token_index = index % TOKENS_PER_LANE
                        timestamp = max(time_ns(), last_by_token.get(token_index, 0) + 1)
                        last_by_token[token_index] = timestamp
                        if not transport.enqueue(_record(lane, index, timestamp)):
                            raise RuntimeError(f"{lane}: event transport rejected index {index}")
                except Exception as exc:
                    producer_errors.append(f"{lane}: {type(exc).__name__}: {exc}")

            fast_threads = [
                Thread(target=produce, args=(lane, 0, events_per_lane), daemon=True)
                for lane in ("spot", "futures")
            ]
            for worker in fast_threads:
                worker.start()
            for worker in fast_threads:
                worker.join(timeout=60.0)
            if any(worker.is_alive() for worker in fast_threads):
                raise TimeoutError("spot/futures producer did not finish")
            if producer_errors:
                raise RuntimeError("; ".join(producer_errors))
            fast_done = _wait_for(lambda: all(
                transport.snapshot()["lanes"][lane]["processed"] == events_per_lane
                for lane in ("spot", "futures")
            ), timeout=60.0)
            fast_lane_seconds = monotonic() - lane_started
            if not fast_done:
                raise RuntimeError("spot/futures did not progress while options lane was blocked")

            release_option.set()
            option_thread = Thread(
                target=produce, args=("options", 1, events_per_lane), daemon=True
            )
            option_started = monotonic()
            option_thread.start()
            option_thread.join(timeout=60.0)
            if option_thread.is_alive():
                raise TimeoutError("options producer did not finish")
            if producer_errors:
                raise RuntimeError("; ".join(producer_errors))
            expected_options = events_per_lane + 1
            if not _wait_for(
                lambda: transport.snapshot()["lanes"]["options"]["processed"] == expected_options,
                timeout=60.0,
            ):
                raise RuntimeError("options lane failed to drain after release")

            total_expected = events_per_lane * 3 + 1
            if not _wait_for(lambda: state.snapshot()["accepted_ticks"] == total_expected, timeout=15.0):
                raise RuntimeError("live state accepted count did not reach expected total")
            transport_snapshot = transport.snapshot()
            lane_metrics = {
                lane: {
                    "accepted": transport_snapshot["lanes"][lane]["accepted"],
                    "processed": transport_snapshot["lanes"][lane]["processed"],
                    "max_queue_lag_ms": transport_snapshot["lanes"][lane]["max_queue_lag_ns"] / 1e6,
                    "state_callback_p50_ms": _percentile_ms(state_latencies[lane], 0.50),
                    "state_callback_p95_ms": _percentile_ms(state_latencies[lane], 0.95),
                    "state_callback_p99_ms": _percentile_ms(state_latencies[lane], 0.99),
                }
                for lane in LANES
            }

            replayed = 0
            cursor = 0
            while True:
                page = journal.replay_all_arrivals_page(after_sequence=cursor, limit=10000)
                rows = page["events"]
                if not rows:
                    break
                replayed += len(rows)
                next_cursor = page["next_cursor"]
                if next_cursor is None or next_cursor <= cursor:
                    raise RuntimeError("durable replay cursor did not advance")
                cursor = next_cursor
            if replayed != total_expected:
                raise RuntimeError(f"durable replay mismatch: expected {total_expected}, got {replayed}")
            if any(item["accepted"] != item["processed"] for item in lane_metrics.values()):
                raise RuntimeError("transport lane accepted/processed counts differ")
            if transport_snapshot["lanes"]["options"]["status"] != "RUNNING":
                raise RuntimeError("options lane did not recover to RUNNING")

            return {
                "scenario": "transport_to_live_state_to_durable_journal",
                "events_per_lane": events_per_lane,
                "accepted_and_durable_events": replayed,
                "spot_futures_progress_seconds_while_options_blocked": round(fast_lane_seconds, 6),
                "options_drain_seconds_after_release": round(monotonic() - option_started, 6),
                "lane_metrics": lane_metrics,
                "state_accepted": state.snapshot()["accepted_ticks"],
                "result": "PASS",
            }
        finally:
            release_option.set()
            if not transport.stop(timeout=15.0, drain=True):
                raise RuntimeError("event transport did not drain cleanly")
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
