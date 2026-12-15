"""Offline comparison of ordered alert history against the pre-audit implementation.

Run from the repository root with full base commit history:
PYTHONPATH=backend python backend/benchmarks/iv_alert_history_audit.py
No broker, database, orders or production load is involved.
"""
from __future__ import annotations

import statistics
import subprocess
import sys
import time
from types import ModuleType, SimpleNamespace

from app.scanner.iv_skew_flip.alerts.aggregation import SourceMinuteAggregator
from app.scanner.iv_skew_flip.alerts.models import OptionObservation

BASE_REVISION = "1d000e21d834a1ea4cecabcd0e8abf320cd869c1"
NS = 1_000_000_000


def baseline_class():
    source = subprocess.check_output([
        "git", "show",
        f"{BASE_REVISION}:backend/app/scanner/iv_skew_flip/alerts/aggregation.py",
    ], text=True)
    name = "app.scanner.iv_skew_flip.alerts.baseline_aggregation"
    module = ModuleType(name)
    sys.modules[name] = module
    exec(compile(source, "baseline_aggregation.py", "exec"), module.__dict__)
    return module.SourceMinuteAggregator


def main():
    count, samples_per_contract = 26, 1000
    now = 1_800_000_000_000_000_000
    base = now - samples_per_contract * NS
    rows = {
        str(t): tuple(
            OptionObservation(str(t), "NIFTY", "2027-02-11", 25000 + 50 * (t // 2),
                "CE" if t % 2 == 0 else "PE", base + i * NS, base + i * NS,
                base + i * NS, 25000, 12, "BROKER_NATIVE", 99, 101, 100, 1000,
                base + i * NS, i, "ANGEL_ONE", base + i * NS)
            for i in range(samples_per_contract)
        ) for t in range(count)
    }
    spot = tuple((base + i * NS, 25000.0 + i / 1000) for i in range(samples_per_contract))
    sampler = SimpleNamespace(history_snapshot=lambda token: rows[token],
                              spot_history_snapshot=lambda **_: spot)
    latest = tuple(items[-1] for items in rows.values())
    current_spot = SimpleNamespace(price=25001, timestamp_ns=now)
    for cls in (baseline_class(), SourceMinuteAggregator):
        restore, refresh = [], []
        for _ in range(3):
            aggregator = cls()
            started = time.perf_counter()
            aggregator.restore_sampler_history(sampler, tuple(rows), now_ns=now)
            restore.append((time.perf_counter() - started) * 1000)
            for _ in range(30):
                started = time.perf_counter()
                aggregator.ingest(latest, current_spot, now_ns=now)
                for row in latest:
                    key = (row.source_timestamp_ns, row.oi_timestamp_ns)
                    if cls is SourceMinuteAggregator:
                        last = aggregator.option_tail(row.token, before=key, now_ns=now, limit=4)
                        wall = aggregator.option_tail(row.token, before=key, now_ns=now, limit=3,
                                                      predicate=lambda item: item.oi is not None)
                    else:
                        full = tuple(item for item in aggregator.option_history(row.token, now_ns=now)
                                     if (item.source_timestamp_ns, item.oi_timestamp_ns) < key)
                        last = full[-4:]
                        wall = tuple(item for item in full if item.oi is not None)[-3:]
                    # Both algorithms must supply exactly the same observations.
                    assert last == rows[row.token][-5:-1] and wall == rows[row.token][-4:-1]
                refresh.append((time.perf_counter() - started) * 1000)
        print(cls.__module__, f"restore median {statistics.median(restore):.3f}ms; "
              f"refresh median {statistics.median(refresh):.3f}ms", flush=True)


if __name__ == "__main__":
    main()
