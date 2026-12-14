#!/usr/bin/env python3
"""Offline roster-epoch diagnostics; never changes or certifies an observation."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

STREAMS = {"NIFTY_WEEKLY": 26, "BANKNIFTY_MONTHLY": 22}
COUNTERS = {
    "consumer": ("processed", "filtered", "projection_checkpoint_batches", "errors", "recoveries"),
    "sampler": ("deadline_misses", "history_persisted_count", "history_persistence_dropped_count"),
}


def nonnegative(value):
    return type(value) is int and value >= 0


def hex_string(value, length):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{%d}" % length, value) is not None


def analyze(raw):
    """Report observed delta lower bounds only within uninterrupted roster epochs.

    An unchanged roster hash does not prove process/consumer generation continuity.
    Adjacent decreases, malformed rows and sample errors split the epoch. All
    boundary intervals are excluded; the original collector verdict is retained.
    """
    if not 0 < len(raw) <= 32_000_000:
        raise ValueError("INVALID_ARTIFACT_SIZE")
    doc = json.loads(raw)
    if (not isinstance(doc, dict) or type(doc.get("schema_version")) is not int
            or doc["schema_version"] not in (1, 2, 3)
            or doc.get("evidence_kind") != "market_hours_integrity_observation"
            or doc.get("phase") not in ("baseline", "pressure", "recovery")
            or not hex_string(doc.get("expected_sha"), 40)
            or not isinstance(doc.get("summary"), dict)
            or type(doc["summary"].get("observation_complete")) is not bool
            or doc["summary"].get("production_certified") is not False
            or not isinstance(doc.get("samples"), list) or not doc["samples"]):
        raise ValueError("INVALID_OBSERVATION")
    if doc["schema_version"] in (2, 3) and not hex_string(doc.get("collector_sha256"), 64):
        raise ValueError("MISSING_COLLECTOR_DIGEST")
    identity = doc.get("identity_start")
    same_identity = (isinstance(identity, dict) and identity == doc.get("identity_end")
                     and identity.get("checkout_sha") == identity.get("deployed_sha") == doc["expected_sha"]
                     and nonnegative(identity.get("main_pid")) and identity["main_pid"] > 0
                     and nonnegative(identity.get("start_monotonic_us")) and identity["start_monotonic_us"] > 0
                     and nonnegative(identity.get("restarts"))
                     and all(hex_string(identity.get(k), 64) for k in ("host_id_sha256", "boot_id_sha256")))
    if not same_identity:
        raise ValueError("UNVERIFIED_RUNTIME_IDENTITY")
    rows = doc["samples"]
    stamps = [row.get("wall_start_ms") if isinstance(row, dict) else None for row in rows]
    if (not all(nonnegative(t) for t in stamps)
            or any(b <= a for a, b in zip(stamps, stamps[1:]))):
        raise ValueError("INVALID_TIMELINE")
    interval = doc.get("interval_seconds")
    if type(interval) is not int or not 10 <= interval <= 60:
        raise ValueError("INVALID_INTERVAL")
    result = {}
    for stream, expected in STREAMS.items():
        totals = {f"{owner}.{field}": 0 for owner, fields in COUNTERS.items() for field in fields}
        epochs = []
        matches = {"shared_full": 0, "native_iv_full": 0, "zero_sampler_records": 0}
        invalid = 0
        boundaries = {"roster_or_expiry_change": 0, "counter_decrease": 0, "sample_gap": 0}
        previous = None
        for i, row in enumerate(rows):
            try:
                if row["error"] is not None:
                    raise ValueError
                chain = row["snapshot"]["chains"][stream]
                roster, expiry = chain["roster_sha256"], chain["expiry"]
                if not hex_string(roster, 64) or not isinstance(expiry, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", expiry):
                    raise ValueError
                values = {f"{owner}.{field}": chain[owner]["counters"][field]
                          for owner, fields in COUNTERS.items() for field in fields}
                shared = chain["option_feed"]["fresh_contracts"]
                native = chain["broker_iv"]["fresh_contracts"]
                records = chain["sampler"]["gauges"]["sample_count"]
                if not all(nonnegative(v) for v in (*values.values(), shared, native, records)):
                    raise ValueError
                if (chain["option_feed"]["expected_contracts"] != expected
                        or chain["broker_iv"]["expected_contracts"] != expected
                        or shared > expected or native > expected):
                    raise ValueError
            except (KeyError, TypeError, ValueError):
                invalid += 1
                previous = None
                continue
            matches["shared_full"] += shared == expected
            matches["native_iv_full"] += native == expected
            matches["zero_sampler_records"] += records == 0
            reason = "start"
            if previous is not None:
                j, old_roster, old_expiry, old = previous
                if i != j + 1 or stamps[i] - stamps[j] > interval * 1500:
                    reason = "sample_gap"
                elif (roster, expiry) != (old_roster, old_expiry):
                    reason = "roster_or_expiry_change"
                elif any(values[key] < old[key] for key in values):
                    reason = "counter_decrease"
                else:
                    reason = None
            elif i > 0:
                reason = "sample_gap"
            if reason is not None:
                if reason in boundaries:
                    boundaries[reason] += 1
                epochs.append({"first_sample": i, "last_sample": i, "first_ms": stamps[i],
                               "last_ms": stamps[i], "boundary": reason,
                               "adjacent_delta_lower_bounds": dict.fromkeys(totals, 0)})
            else:
                epoch = epochs[-1]
                epoch["last_sample"], epoch["last_ms"] = i, stamps[i]
                for key, value in values.items():
                    difference = value - old[key]
                    epoch["adjacent_delta_lower_bounds"][key] += difference
                    totals[key] += difference
            previous = (i, roster, expiry, values)
        result[stream] = {"expected_contracts": expected, "sample_count": len(rows),
                          "invalid_samples": invalid, **matches, "boundaries": boundaries,
                          "adjacent_delta_lower_bounds": totals, "epochs": epochs}
    return {"source_sha256": hashlib.sha256(raw).hexdigest(), "source_schema_version": doc["schema_version"],
            "runtime_sha": doc["expected_sha"], "phase": doc["phase"],
            "source_observation_complete": doc["summary"]["observation_complete"],
            "production_certified": False, "streams": result,
            "notes": ["No changed verdict; this report is diagnostic, not a certification gate.",
                      "Boundary and missing intervals are excluded; deltas are observed lower bounds.",
                      "A roster hash is not a sampler generation ID; hidden transitions may occur."]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    args = parser.parse_args()
    try:
        if args.artifact.stat().st_size > 32_000_000:
            raise ValueError("INVALID_ARTIFACT_SIZE")
        report = analyze(args.artifact.read_bytes())
    except (OSError, ValueError, TypeError):
        parser.exit(2, "Invalid or incompatible observation artifact\n")
    print(json.dumps(report, indent=2, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
