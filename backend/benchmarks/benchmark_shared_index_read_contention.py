"""Offline 52-instrument read contention benchmark; no broker or durability.

Run on the same two CPU cores against both source trees, e.g.:
  PYTHONPATH=backend taskset -c 0,1 python backend/benchmarks/benchmark_shared_index_read_contention.py
The snapshot fingerprint excludes the source timestamp and clock-dependent freshness fields.
"""
from argparse import ArgumentParser
from dataclasses import replace
from hashlib import sha256
import json
from statistics import median
from threading import Event, Thread
from time import monotonic_ns, sleep, thread_time_ns, time_ns

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_cache import BoundedMarketDataCache, get_shared_market_data_cache
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState


def roster(stamp):
    for i in range(52):
        kind = InstrumentType.INDEX if i < 2 else InstrumentType.FUTURE if i < 4 else InstrumentType.OPTION
        venue = "NSE" if i < 2 else "NFO"
        yield MarketDataRecord(
            InstrumentKey(venue, venue, str(i)), f"SYNTH-{i}", kind, stamp,
            ltp=100.0 + i, bid=99.0 + i, ask=101.0 + i, bid_qty=50, ask_qty=60,
            underlying=("NIFTY", "BANKNIFTY")[i % 2],
            strike=25000 + i * 50 if i >= 4 else None,
            option_type=(OptionType.CALL if i % 2 else OptionType.PUT) if i >= 4 else None,
            volume=1000, oi=2000, payload={"fixture": "synthetic", "book": [1, 2, 3]},
        )


def seed():
    get_shared_market_data_cache().clear()
    state = SharedIndexMarketDataState()
    stamp = time_ns() - 11_000_000_000
    records = tuple(roster(stamp))
    for j in range(512):
        for rec in records:
            assert state.on_record(replace(
                rec, timestamp_ns=stamp + j * 20_000_000,
                ltp=rec.ltp + j * .01, bid_qty=50 + j % 17,
                volume=1000 + j if j % 4 == 3 else None,
                oi=2000 + j if j % 4 == 3 else None,
            ))
    return state, records


def cpu_ms(callback, n, repeats=5):
    samples = []
    for _ in range(repeats):
        start = thread_time_ns()
        for i in range(n):
            callback(i)
        samples.append((thread_time_ns() - start) / 1e6)
    return round(median(samples), 3)


def p99_ms(values):
    return round(sorted(values)[int((len(values) - 1) * .99)] / 1e6, 3)


def mixed(state, records, count, rate):
    stop = Event()
    readers = []
    report = []
    errors = []

    def reader():
        polls, cpu = 0, 0
        try:
            while not stop.is_set():
                started = thread_time_ns()
                assert len(state.records_snapshot()) == 52
                assert state.snapshot()["instrument_count"] == 52
                cpu += thread_time_ns() - started
                polls += 1
                stop.wait(max(0, .05 - (thread_time_ns() - started) / 1e9))
        except BaseException as exc:
            errors.append(repr(exc))
            stop.set()
        finally:
            report.append((polls, cpu))

    for _ in range(2):
        worker = Thread(target=reader)
        readers.append(worker)
        worker.start()
    latency = []
    service = []
    start = monotonic_ns()
    source_start = time_ns()
    accepted = 0
    cpu_start = thread_time_ns()
    try:
        for i in range(count):
            due = start + i * 1_000_000_000 // rate
            remaining = due - monotonic_ns()
            if remaining > 0:
                sleep(remaining / 1e9)
            before = monotonic_ns()
            accepted += state.on_record(replace(
                records[i % len(records)], timestamp_ns=source_start + i * 1_000_000_000 // rate,
                ltp=100 + i % 200, volume=2000 + i, oi=3000 + i,
            ))
            after = monotonic_ns()
            latency.append(after - due)
            service.append(after - before)
    finally:
        stop.set()
        for worker in readers:
            worker.join(5)
    assert accepted == count and not errors and all(not worker.is_alive() for worker in readers)
    return {
        "accepted": accepted, "target_rate_per_second": rate,
        "writer_cpu_ms": round((thread_time_ns() - cpu_start) / 1e6, 3),
        "paced_completion_p99_ms": p99_ms(latency), "writer_service_p99_ms": p99_ms(service),
        "reader_polls": sum(polls for polls, _ in report),
        "reader_cpu_ms_per_poll": round(sum(cpu for _, cpu in report) / max(1, sum(polls for polls, _ in report)) / 1e6, 3),
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--ticks", type=int, default=6000)
    parser.add_argument("--rate", type=int, default=2000)
    args = parser.parse_args()
    state, records = seed()
    snapshot = state.records_snapshot()
    for row in snapshot:
        for key in ("feed_age_seconds", "fresh", "timestamp_ns"):
            row.pop(key)
    fingerprint = sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
    cache = BoundedMarketDataCache(max_entries=512, ttl_seconds=600)
    for i in range(512):
        cache.put(str(i), {"last": i})
    result = {
        "instrument_count": len(records),
        "history_rows": sum(len(h) for h in state._tick_history.values()),
        "snapshot_fingerprint": fingerprint,
        "snapshot_100_polls_cpu_ms": cpu_ms(lambda _: state.records_snapshot(), 100),
        "health_1000_polls_cpu_ms": cpu_ms(lambda _: state.snapshot(), 1000),
        "cache_10000_updates_cpu_ms": cpu_ms(lambda i: cache.put(str(i % 512), {"last": i}), 10000),
        "mixed_two_readers": mixed(state, records, args.ticks, args.rate),
    }
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
