"""Offline per-receipt scheduler-path CPU/allocation benchmark (no I/O).

Run identical script with PYTHONPATH pointing at each backend source tree.
This measures receipt overhead only, not durable fsync, network or VPS latency.
"""
import argparse
import json
from statistics import median
from time import thread_time_ns
import tracemalloc

from app.market_data.shared_index_admission_continuation import AdmissionTicket


def run(count, repeats):
    samples = []
    for _ in range(repeats):
        notified = 0

        def wake():
            nonlocal notified
            notified += 1

        start = thread_time_ns()
        for _ in range(count):
            receipt = AdmissionTicket()
            receipt._notify_when_done(wake)
            receipt._resolve()
            assert receipt.result() == (True, None)
        samples.append((thread_time_ns()-start)/1e6)
        assert notified == count
    tracemalloc.start()
    before, _ = tracemalloc.get_traced_memory()
    receipts = [AdmissionTicket() for _ in range(4096)]
    after, _ = tracemalloc.get_traced_memory()
    assert len(receipts) == 4096
    tracemalloc.stop()
    return {"receipts_per_run": count, "repeats": repeats,
            "median_thread_cpu_ms": round(median(samples), 3),
            "retained_4096_receipts_bytes": after-before}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=100000)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    if args.count < 1 or args.repeats < 1:
        parser.error("positive count and repeats required")
    print(json.dumps(run(args.count, args.repeats)))
