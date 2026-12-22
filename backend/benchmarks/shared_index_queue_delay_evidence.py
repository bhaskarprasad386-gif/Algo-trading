"""Post-drain queue delay evidence for the synthetic sustained admission gate.

No production code, scheduling, threshold or admission decision changes.
Each sample belongs to the same event: (total ms, dispatch ms, handler ms,
instrument key, enqueue monotonic ns). Bucket by enqueue time rather than
completion time so a late drain cannot hide an ingress backlog.
"""
from collections import defaultdict


def queue_delay_evidence(samples, budget_ms, *, top=8):
    if not samples or budget_ms <= 0 or not 1 <= top <= 16:
        raise ValueError("samples, positive budget and bounded top required")
    origin = min(row[4] for row in samples)
    by_key = defaultdict(list)
    by_second = defaultdict(list)
    for row in samples:
        _, _, _, key, stamp = row
        by_key[key].append(row)
        by_second[(stamp-origin)//1_000_000_000].append(row)

    def summarize(groups, name):
        result = []
        for label, rows in groups.items():
            count = len(rows)
            rank = int((count-1)*.99)
            over = sum(r[0] > budget_ms for r in rows)
            dispatch_over = sum(r[1] > budget_ms for r in rows)
            result.append({
                name: label, "events": count, "total_over_budget": over,
                "dispatch_over_budget": dispatch_over,
                "total_p99_ms": round(sorted(r[0] for r in rows)[rank],3),
                "dispatch_p99_ms": round(sorted(r[1] for r in rows)[rank],3),
                "handler_p99_ms": round(sorted(r[2] for r in rows)[rank],3),
                "max_dispatch_ms": round(max(r[1] for r in rows),3),
            })
        # Show the highest count of dispatch-over-budget events first, then
        # p99 dispatch time. Never describe a small group p99 as lane p99.
        result.sort(key=lambda r: (-r["dispatch_over_budget"],-r["dispatch_p99_ms"],r[name]))
        return result

    keys = summarize(by_key,"instrument")
    seconds = summarize(by_second,"enqueue_second")
    delayed = [r["enqueue_second"] for r in seconds if r["dispatch_over_budget"]]
    return {
        "attribution_scope":"SYNTHETIC_EVENT_QUEUE_TIMING_NOT_CAUSAL_PROOF",
        "origin":"EARLIEST_LANE_ENQUEUE_MONOTONIC_CLOCK",
        "events":len(samples), "instrument_count":len(keys),
        "enqueue_second_count":len(seconds),
        "instruments_with_dispatch_over_budget":sum(r["dispatch_over_budget"]>0 for r in keys),
        "seconds_with_dispatch_over_budget":len(delayed),
        "first_dispatch_over_budget_second":min(delayed,default=None),
        "last_dispatch_over_budget_second":max(delayed,default=None),
        "worst_instruments":keys[:top],
        "worst_enqueue_seconds":seconds[:top],
    }
