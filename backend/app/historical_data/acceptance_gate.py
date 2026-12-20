"""Offline, fail-closed production acceptance gate for historical research.

Consumes operator-supplied evidence only. Never accesses Drive, VPS, broker,
backup services or trading strategies. No implicit PASS defaults.
"""
import argparse
import json
from pathlib import Path

GATES = (
    "deployment_sha", "backup_isolation", "live_feed_isolation",
    "drive_readback_sha256", "source_row_reconciliation",
    "coverage_16_17_18", "disk_reserve", "cache_eviction",
    "one_day_benchmark", "month_30_fixture", "year_365_fixture",
    "interrupted_transfer_recovery", "restore_sha256",
)
# Future capacity is tested with synthetic fixtures, never invented historical sessions.
# Real multi-day performance evidence becomes relevant only after data accumulates.
STATUSES = frozenset(("PASS", "FAIL", "PENDING", "PARTIAL"))


def evaluate(evidence):
    if not isinstance(evidence, dict):
        raise ValueError("evidence must be a JSON object")
    gates = evidence.get("gates")
    if not isinstance(gates, dict):
        raise ValueError("gates must be a JSON object")
    unexpected = sorted(set(gates) - set(GATES))
    if unexpected:
        raise ValueError("unknown gates: " + ", ".join(unexpected))
    results = {}
    for name in GATES:
        item = gates.get(name)
        if not isinstance(item, dict):
            results[name] = "PENDING"
            continue
        status = item.get("status")
        if status not in STATUSES:
            raise ValueError("invalid status for " + name)
        if status == "PASS":
            if not isinstance(item.get("evidence"), str) or not item["evidence"].strip():
                raise ValueError("PASS requires an evidence reference: " + name)
            if not isinstance(item.get("sha256"), str) or len(item["sha256"]) != 64 or any(c not in "0123456789abcdef" for c in item["sha256"]):
                raise ValueError("PASS requires a lowercase SHA256 digest: " + name)
        results[name] = status
    counts = {status: sum(v == status for v in results.values())
              for status in ("PASS", "FAIL", "PARTIAL", "PENDING")}
    return {"status": "READY" if counts["PASS"] == len(GATES) else "NOT_READY",
            "counts": counts, "gates": results}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        with args.evidence.open("r", encoding="utf-8") as f:
            result = evaluate(json.load(f))
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        print(json.dumps({"status": "INVALID_EVIDENCE",
                          "error": type(exc).__name__}))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "READY" else 2


if __name__ == "__main__":
    raise SystemExit(main())
