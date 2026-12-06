#!/usr/bin/env python3
"""Execute the real Early Move detector over captured, read-only JSONL events.

The harness has no broker, database, persistence, order-routing or service hooks.
Expected states are loaded from a separate oracle file and never fed to the detector.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import math
import re
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from typing import Any

from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

STATE_FIELDS = (
    "state", "direction", "signals_allowed", "score", "contracts_confirming",
    "qualifying_tokens", "source_timestamp_ns", "spot_timestamp_ns",
    "spot_change_pct", "spot_change_60s_pct", "reason",
)


class ReplayError(ValueError):
    pass


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def read_jsonl(path: Path, label: str) -> list[dict[str, Any]]:
    rows = []
    with path.open(encoding="utf-8") as stream:
        for number, line in enumerate(stream, 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ReplayError(f"{label}:{number}: invalid JSON: {exc}") from exc
            if not isinstance(item, dict):
                raise ReplayError(f"{label}:{number}: each row must be an object")
            rows.append(item)
    if not rows:
        raise ReplayError(f"{label}: no rows")
    return rows


def canonical_state(state: dict[str, Any]) -> dict[str, Any]:
    return {key: state.get(key) for key in STATE_FIELDS}


def execute_replay(manifest_path: Path) -> dict[str, Any]:
    manifest_path = manifest_path.resolve(strict=True)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or type(manifest.get("schema_version")) is not int or manifest["schema_version"] != 1:
        raise ReplayError("manifest schema_version must be integer 1")
    if manifest.get("evidence_kind") != "captured_historical":
        raise ReplayError("only captured_historical evidence may be replayed")
    for key in ("repository_commit", "harness_version", "source_provider", "source_event_id_namespace", "underlying", "expiry_class", "session_date"):
        if not isinstance(manifest.get(key), str) or not manifest[key].strip():
            raise ReplayError(f"{key} is required")
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", manifest["repository_commit"]):
        raise ReplayError("repository_commit must be a full lowercase Git commit SHA")
    if manifest["underlying"] not in {"NIFTY", "BANKNIFTY"}:
        raise ReplayError("underlying must be NIFTY or BANKNIFTY")
    expected_expiry = "WEEKLY" if manifest["underlying"] == "NIFTY" else "MONTHLY"
    if manifest["expiry_class"] != expected_expiry:
        raise ReplayError("underlying/expiry_class mismatch")

    root = manifest_path.parent
    events_spec, oracle_spec = manifest.get("source_events"), manifest.get("independent_oracle")
    for label, spec in (("source_events", events_spec), ("independent_oracle", oracle_spec)):
        if not isinstance(spec, dict) or not isinstance(spec.get("path"), str) or not isinstance(spec.get("sha256"), str):
            raise ReplayError(f"{label} path and sha256 are required")
        candidate = (root / spec["path"]).resolve(strict=True)
        if root.resolve() not in candidate.parents or not candidate.is_file():
            raise ReplayError(f"{label} must be a file under manifest directory")
        if digest(candidate) != spec["sha256"].lower():
            raise ReplayError(f"{label} SHA-256 mismatch")
        if label == "source_events":
            event_path = candidate
        else:
            oracle_path = candidate

    oracle_meta = manifest.get("oracle_metadata")
    if not isinstance(oracle_meta, dict) or oracle_meta.get("independent_of_detector_output") is not True:
        raise ReplayError("oracle must be explicitly independent of detector output")
    for key in ("author", "methodology", "reference"):
        if not isinstance(oracle_meta.get(key), str) or not oracle_meta[key].strip():
            raise ReplayError(f"oracle_metadata.{key} is required")

    events = read_jsonl(event_path, "source_events")
    oracle_rows = read_jsonl(oracle_path, "independent_oracle")
    oracle: dict[str, dict[str, Any]] = {}
    for row in oracle_rows:
        delivery_id = row.get("delivery_id")
        expected = row.get("expected_state")
        if not isinstance(delivery_id, str) or not delivery_id or delivery_id in oracle:
            raise ReplayError("oracle delivery_id must be non-empty and unique")
        if not isinstance(expected, dict) or not set(STATE_FIELDS).issubset(expected):
            raise ReplayError(f"oracle {delivery_id} is missing expected state fields")
        oracle[delivery_id] = expected

    detector = IVEarlyMoveDetector()
    seen_deliveries: set[str] = set()
    source_fingerprints: dict[str, str] = {}
    previous_delivery_sequence: int | None = None
    previous_now_ns: int | None = None
    comparisons = []
    class_counts: Counter[str] = Counter()
    for index, event in enumerate(events):
        event_id = event.get("source_event_id")
        delivery_id = event.get("delivery_id")
        if (not isinstance(event_id, str) or not event_id.startswith(manifest["source_event_id_namespace"])
                or not isinstance(delivery_id, str) or not delivery_id or delivery_id in seen_deliveries):
            raise ReplayError(f"delivery {index} has missing, duplicate or out-of-namespace identity")
        seen_deliveries.add(delivery_id)
        source_ts, sequence = event.get("source_timestamp_ns"), event.get("source_sequence")
        delivery_sequence = event.get("delivery_sequence")
        if any(isinstance(v, bool) or not isinstance(v, int) or v <= 0
               for v in (source_ts, sequence, delivery_sequence)):
            raise ReplayError(f"{delivery_id}: source and delivery sequences/timestamps must be positive integers")
        if previous_delivery_sequence is not None and delivery_sequence <= previous_delivery_sequence:
            raise ReplayError(f"{delivery_id}: delivery_sequence must be strictly increasing")
        previous_delivery_sequence = delivery_sequence
        event_class = event.get("event_class")
        if not isinstance(event_class, str) or not event_class:
            raise ReplayError(f"{event_id}: event_class required")
        class_counts[event_class] += 1

        now_ns, spot_price = event.get("now_ns"), event.get("spot_price")
        quotes, metrics = event.get("quotes"), event.get("metrics")
        if (isinstance(now_ns, bool) or not isinstance(now_ns, int) or now_ns <= 0
                or isinstance(spot_price, bool) or not isinstance(spot_price, (int, float))
                or not math.isfinite(float(spot_price)) or float(spot_price) <= 0):
            raise ReplayError(f"{event_id}: now_ns must be positive and spot_price finite and positive")
        if now_ns < source_ts:
            raise ReplayError(f"{delivery_id}: now_ns precedes source event timestamp")
        if previous_now_ns is not None and now_ns < previous_now_ns:
            raise ReplayError(f"{delivery_id}: now_ns must be non-decreasing in delivery order")
        previous_now_ns = now_ns
        if not isinstance(quotes, list) or not isinstance(metrics, list):
            raise ReplayError(f"{delivery_id}: quotes and metrics must be arrays")
        # A source identity may be delivered more than once. Repeated deliveries
        # must carry the same immutable source payload; arrival metadata and the
        # processing clock are deliberately excluded from this fingerprint.
        source_payload = {
            key: value for key, value in event.items()
            if key not in {"delivery_id", "delivery_sequence", "now_ns"}
        }
        fingerprint = hashlib.sha256(
            json.dumps(source_payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        ).hexdigest()
        prior_fingerprint = source_fingerprints.setdefault(event_id, fingerprint)
        if prior_fingerprint != fingerprint:
            raise ReplayError(f"{delivery_id}: repeated source_event_id has conflicting source payload")
        quote_objects = []
        for quote in quotes:
            if not isinstance(quote, dict):
                raise ReplayError(f"{delivery_id}: quote must be an object")
            quote_objects.append(SimpleNamespace(**quote))
        actual = detector.update(
            quotes=quote_objects,
            metrics=metrics,
            spot_price=spot_price,
            now_ns=now_ns,
            spot_timestamp_ns=event.get("spot_timestamp_ns"),
        )
        actual_state = canonical_state(actual)
        expected_state = oracle.get(delivery_id)
        if expected_state is None:
            raise ReplayError(f"{delivery_id}: independent oracle row missing")
        expected_projection = {key: expected_state.get(key) for key in STATE_FIELDS}
        comparisons.append({
            "source_event_id": event_id,
            "delivery_id": delivery_id,
            "delivery_sequence": delivery_sequence,
            "event_class": event_class,
            "match": actual_state == expected_projection,
            "expected_state": expected_projection,
            "actual_state": actual_state,
        })

    if set(oracle) != seen_deliveries:
        raise ReplayError("oracle and delivery identities differ")
    mismatch_count = sum(not row["match"] for row in comparisons)
    return {
        "schema_version": 1,
        "decision": "BATCH6_DETECTOR_REPLAY_MATCHED" if mismatch_count == 0 else "BATCH6_DETECTOR_REPLAY_MISMATCH",
        "detector_executed": True,
        "detector": "app.scanner.iv_skew_flip.early_move.IVEarlyMoveDetector",
        "evidence_kind": "captured_historical",
        "source_events_sha256": digest(event_path),
        "independent_oracle_sha256": digest(oracle_path),
        "event_count": len(events),
        "unique_source_event_count": len(source_fingerprints),
        "delivery_count": len(seen_deliveries),
        "duplicate_source_deliveries": len(seen_deliveries) - len(source_fingerprints),
        "event_class_counts": dict(sorted(class_counts.items())),
        "matched_events": len(events) - mismatch_count,
        "mismatched_events": mismatch_count,
        "strategy_performance_evaluated": False,
        "comparisons": comparisons,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    args = parser.parse_args()
    try:
        report = execute_replay(Path(args.manifest))
    except (OSError, json.JSONDecodeError, ReplayError, TypeError) as exc:
        print(json.dumps({"status": "INVALID_OR_INCOMPLETE", "error": str(exc)}, indent=2), file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["mismatched_events"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
