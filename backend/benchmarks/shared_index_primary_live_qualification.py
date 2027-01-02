"""Exact receipt-to-primary-scanner-callback gate, independent of durable ACK.

All work here is benchmark-only. A synthetic scanner callback observes the
same primary hub worker path as real primary consumers; this does not claim
to qualify the actual strategy computations, broker network or Telegram.
"""
from collections import defaultdict
from math import isfinite
from time import monotonic_ns

LANE_BY_KIND = {"index": "spot", "future": "futures", "option": "options"}
MEASUREMENT = "NORMALIZED_RECEIVE_MONOTONIC_TO_PRIMARY_CONSUMER_CALLBACK_COMPLETION"
MAX_BUDGET_NS = 500_000_000


class PrimaryLiveLatencyAudit:
    def __init__(self):
        self._samples = defaultdict(list)
        self._invalid = defaultdict(int)

    def record_completion(self, record, *, completed_ns=None):
        # Called at the end of the healthy callback, not at queue admission
        # or historical receipt. The hub also independently measures return.
        lane = LANE_BY_KIND[record.instrument_type.value]
        received = record.received_at_monotonic_ns
        end = monotonic_ns() if completed_ns is None else completed_ns
        if type(received) is not int or type(end) is not int or not 0 < received <= end:
            self._invalid[lane] += 1
            return
        self._samples[lane].append(end - received)

    def qualify(self, targets, budget_ms, *, projection, consumer):
        if type(budget_ms) not in (int, float) or not isfinite(budget_ms) or budget_ms <= 0:
            raise ValueError("invalid live latency budget")
        budget_ns = int(min(MAX_BUDGET_NS / 1_000_000, budget_ms) * 1_000_000)
        expected = sum(targets.values())
        lanes, violations = {}, []
        # Compare integer nanoseconds, never rounded display values.
        for lane, count in targets.items():
            samples = sorted(self._samples.get(lane, ()))
            invalid = self._invalid.get(lane, 0)
            over = sum(value > budget_ns for value in samples)
            maximum = samples[-1] if samples else None
            p99 = samples[int((len(samples)-1)*.99)] if samples else None
            lanes[lane] = {
                "expected": count, "sample_count": len(samples),
                "invalid_clock_count": invalid, "over_budget_count": over,
                "max_ns": maximum, "p99_ns": p99,
                "max_ms": round(maximum/1e6, 3) if maximum is not None else None,
                "p99_ms": round(p99/1e6, 3) if p99 is not None else None,
            }
            if len(samples) != count or invalid:
                violations.append(f"primary_{lane}_coverage")
            if over:
                violations.append(f"primary_{lane}_max")
        if (set(self._samples) | set(self._invalid)) - set(targets):
            violations.append("primary_unexpected_lane")
        # Independently reconcile both production worker boundaries. The hub
        # samples after callback return; dropping the last timing sample or
        # failing during publication cannot produce a passing report.
        if (projection.get("ready") is not True or projection.get("error") is not None
                or projection.get("processed") != expected
                or projection.get("rejected") != 0 or projection.get("overflow") != 0
                or projection.get("invalid_clock_count") != 0
                or projection.get("over_500ms_count") != 0
                or type(projection.get("max_lag_ns")) is not int
                or not 0 <= projection["max_lag_ns"] <= budget_ns):
            violations.append("primary_projection")
        if (consumer.get("status") != "RUNNING" or consumer.get("primary_live") is not True
                or consumer.get("accepted") != expected or consumer.get("processed") != expected
                or consumer.get("rejected") != 0 or consumer.get("errors") != 0
                or consumer.get("live_receive_to_callback_count") != expected
                or consumer.get("live_receive_to_callback_clock_unavailable") != 0
                or consumer.get("live_receive_to_callback_over_500ms") != 0
                or type(consumer.get("live_receive_to_callback_max_ns")) is not int
                or not 0 <= consumer["live_receive_to_callback_max_ns"] <= budget_ns):
            violations.append("primary_consumer")
        return {
            "measurement": MEASUREMENT, "budget_ns": budget_ns,
            "expected": expected, "lanes": lanes,
            "projection": projection, "consumer": consumer,
            "violations": violations,
        }


def gate_paced_delivery(lanes, budget_ms, *, independent_primary, primary_audit=None):
    # Embedded legacy/durable-first profiles retain their existing qualification.
    # In isolated recorder-process mode the existing measurements are
    # receipt/SQLite-facing state diagnostics, not the primary scanner SLO.
    violations = [lane for lane, info in lanes.items() if info["status"] != "RUNNING"]
    if independent_primary:
        if primary_audit is None:
            violations.append("primary_evidence_missing")
        else:
            violations.extend(primary_audit["violations"])
    else:
        violations.extend(lane for lane, info in lanes.items()
                          if info["status"] == "RUNNING" and info["p99_ms"] > budget_ms)
    return violations


def requires_independent_primary(*, recorder_process):
    """Every isolated recorder, including external replay + sync fallback.

    Embedded legacy profiles retain their existing separate qualification.
    Neither the admission batching mode nor external pressure can opt out of
    the strict live callback gate for an isolated recorder.
    """
    return recorder_process is True


def gate_profile_delivery(lanes, budget_ms, *, recorder_process, primary_audit,
                          recorder, expected):
    """Keep the primary scanner SLA separate from durable receipt integrity."""
    independent = requires_independent_primary(recorder_process=recorder_process)
    violations = gate_paced_delivery(lanes, budget_ms, independent_primary=independent,
                                     primary_audit=primary_audit)
    if independent:
        # A fast primary callback is not a substitute for historical durability.
        # Exact FIFO and SQLite drain are also reconciled by the caller.
        for key, value in (("ipc_acked", expected), ("ipc_ack_timeouts", 0),
                           ("ipc_uncertain", 0), ("ipc_rejected", 0)):
            actual = recorder.get(key)
            if type(actual) is not int or actual != value:
                violations.append(key)
    return violations
