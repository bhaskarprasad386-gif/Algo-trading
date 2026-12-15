#!/usr/bin/env python3
"""Execute the real Early Move detector over captured, read-only JSONL events.

The harness has no broker, database, persistence, order-routing or service hooks.
Expected states are loaded from a separate oracle file and never fed to the detector.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import math
import re
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from typing import Any

from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector

MAX_ARTIFACT_BYTES = 128 * 1024 * 1024
MAX_JSONL_ROWS = 100_000
MAX_JSONL_LINE_BYTES = 2 * 1024 * 1024
REQUIRED_EVENT_CLASSES = frozenset({
    "duplicate_source_identity", "delayed_after_newer",
    "out_of_order_cumulative_volume", "volume_counter_reset_epoch",
    "stale_spot_while_pre_move_held", "conflicting_iv_metric_same_identity",
    "malformed_event_with_valid_sibling",
})

STATE_FIELDS = (
    "state", "direction", "signals_allowed", "score", "contracts_confirming",
    "qualifying_tokens", "source_timestamp_ns", "spot_timestamp_ns",
    "spot_change_pct", "spot_change_60s_pct", "reason",
)

ACCEPTANCE_STATE_FIELDS = STATE_FIELDS + (
    "volume_ratio", "premium_change_pct", "iv_change_points", "evidence_at_ns", "baseline_status",
)


class ReplayError(ValueError):
    pass


def read_jsonl(path: Path, label: str, expected_hash: str) -> list[dict[str, Any]]:
    # Hash exactly the bytes parsed: a separately hashed read could race a
    # file replacement. Bound file, line and row sizes before allocation.
    h = hashlib.sha256()
    rows = []
    size = 0
    with path.open("rb") as stream:
        for number in range(1, MAX_JSONL_ROWS + 2):
            line = stream.readline(MAX_JSONL_LINE_BYTES + 1)
            if not line:
                break
            size += len(line)
            if len(line) > MAX_JSONL_LINE_BYTES or size > MAX_ARTIFACT_BYTES:
                raise ReplayError(f"{label}: artifact size limit exceeded")
            if number > MAX_JSONL_ROWS:
                raise ReplayError(f"{label}: JSONL line limit exceeded")
            h.update(line)
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except (UnicodeError, ValueError, RecursionError) as exc:
                raise ReplayError(f"{label}:{number}: invalid JSON: {exc}") from exc
            if not isinstance(item, dict):
                raise ReplayError(f"{label}:{number}: each row must be an object")
            rows.append(item)
    if h.hexdigest() != expected_hash.lower():
        raise ReplayError(f"{label} SHA-256 mismatch")
    if not rows:
        raise ReplayError(f"{label}: no rows")
    return rows


def _positive_int(value: Any) -> bool:
    return type(value) is int and value > 0


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _quote_identity(row: dict[str, Any], now_ns: int) -> tuple[str, int] | None:
    token, stamp, volume = row.get("token"), row.get("timestamp_ns"), row.get("volume")
    if (not isinstance(token, (str, int)) or isinstance(token, bool) or not token
            or not _positive_int(stamp) or stamp > now_ns
            or type(volume) is not int or volume < 0
            or str(row.get("option_type", "")).upper() not in {"CE", "PE"}):
        return None
    return str(token), stamp


class ReplayCoverage:
    """Track observable edge witnesses, not self-reported event-class labels.

    Raw witnesses and state-oracle matches are necessary but not proof of
    provider authenticity or independence of the supplied oracle.
    """

    def __init__(self) -> None:
        self.witnesses: dict[str, str] = {}
        self.latest_source = 0
        self.latest_spot = 0
        self.latest_quote: dict[str, tuple[int, int]] = {}
        self.previous_state: dict[str, Any] = {}

    def observe(self, event: dict[str, Any], actual: dict[str, Any], *, duplicate: bool) -> None:
        delivery, stamp, now_ns = event["delivery_id"], event["source_timestamp_ns"], event["now_ns"]

        def witness(name: str) -> None:
            self.witnesses.setdefault(name, delivery)

        if duplicate:
            witness("duplicate_source_identity")
        if stamp < self.latest_source:
            witness("delayed_after_newer")
        self.latest_source = max(self.latest_source, stamp)
        spot = event.get("spot_timestamp_ns")
        if _positive_int(spot) and spot <= now_ns:
            if (spot < self.latest_spot and self.previous_state.get("state") == "PRE_MOVE"
                    and actual.get("state") == "PRE_MOVE"
                    and actual.get("signals_allowed") is True
                    and self.previous_state.get("source_timestamp_ns") == actual.get("source_timestamp_ns")
                    and self.previous_state.get("direction") == actual.get("direction")):
                witness("stale_spot_while_pre_move_held")
            self.latest_spot = max(self.latest_spot, spot)
        elif spot is None:
            self.latest_spot = max(self.latest_spot, now_ns)
        self.previous_state = actual
        if spot is not None and (not _positive_int(spot) or spot > now_ns):
            # Detector returns before quote processing on invalid spot clocks.
            return

        metric_rows: dict[tuple[str, int], list[dict[str, Any]]] = {}
        for metric in event["metrics"]:
            if (isinstance(metric, dict) and metric.get("token") is not None
                    and _positive_int(metric.get("source_timestamp_ns"))):
                identity = str(metric["token"]), metric["source_timestamp_ns"]
                metric_rows.setdefault(identity, []).append(metric)
        malformed = valid = False
        for quote in event["quotes"]:
            identity = _quote_identity(quote, now_ns)
            if identity is None:
                malformed = True
                continue
            token, stamp = identity
            bid, ask = _number(quote.get("bid")), _number(quote.get("ask"))
            if bid is None or ask is None or bid <= 0 or ask < bid:
                continue
            mark = (bid + ask) / 2.0
            if not math.isfinite(mark) or (ask - bid) * 100 / mark > 8.0:
                continue
            metrics = metric_rows.get(identity, [])
            if len(metrics) > 1:
                if any(
                    any(row.get(field) != metrics[0].get(field) for field in ("iv", "iv_input", "spot_timestamp_ns"))
                    for row in metrics[1:]
                ):
                    witness("conflicting_iv_metric_same_identity")
                continue
            if len(metrics) != 1:
                continue
            metric = metrics[0]
            metric_spot = metric.get("spot_timestamp_ns")
            if (metric.get("iv_input") != "BID_ASK_MIDPOINT" or not _positive_int(metric_spot)
                    or metric_spot > now_ns or _number(metric.get("iv")) is None):
                continue
            volume = quote["volume"]
            previous = self.latest_quote.get(token)
            if previous is not None:
                if stamp < previous[0] and volume != previous[1]:
                    witness("out_of_order_cumulative_volume")
                elif stamp > previous[0] and volume < previous[1]:
                    witness("volume_counter_reset_epoch")
            if previous is None or stamp > previous[0]:
                valid = True
                self.latest_quote[token] = stamp, volume
        if malformed and valid:
            witness("malformed_event_with_valid_sibling")


def canonical_state(state: dict[str, Any]) -> dict[str, Any]:
    return {key: state.get(key) for key in STATE_FIELDS}


def execute_replay(manifest_path: Path, *, expected_commit: str | None = None) -> dict[str, Any]:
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

    try:
        session_date = date.fromisoformat(manifest["session_date"])
    except ValueError as exc:
        raise ReplayError("session_date must be an ISO calendar date") from exc
    if session_date.isoformat() != manifest["session_date"]:
        raise ReplayError("session_date must use YYYY-MM-DD format")
    if expected_commit is not None and manifest["repository_commit"] != expected_commit:
        raise ReplayError("repository_commit does not match expected replay commit")
    ist = timezone(timedelta(hours=5, minutes=30))
    session_start_ns = int(datetime.combine(session_date, time.min, ist).timestamp()) * 10**9
    session_end_ns = session_start_ns + 86400 * 10**9

    root = manifest_path.parent
    events_spec, oracle_spec = manifest.get("source_events"), manifest.get("independent_oracle")
    for label, spec in (("source_events", events_spec), ("independent_oracle", oracle_spec)):
        if not isinstance(spec, dict) or not isinstance(spec.get("path"), str) or not isinstance(spec.get("sha256"), str):
            raise ReplayError(f"{label} path and sha256 are required")
        if Path(spec["path"]).is_absolute() or not re.fullmatch(r"[0-9a-fA-F]{64}", spec["sha256"]):
            raise ReplayError(f"{label} requires relative path and full SHA-256")
        candidate = (root / spec["path"]).resolve(strict=True)
        if root.resolve() not in candidate.parents or not candidate.is_file():
            raise ReplayError(f"{label} must be a file under manifest directory")
        if label == "source_events":
            event_path = candidate
        else:
            oracle_path = candidate

    if event_path.samefile(oracle_path) or events_spec["sha256"].lower() == oracle_spec["sha256"].lower():
        raise ReplayError("source events and independent oracle must be distinct artifacts")
    oracle_meta = manifest.get("oracle_metadata")
    if not isinstance(oracle_meta, dict) or oracle_meta.get("independent_of_detector_output") is not True:
        raise ReplayError("oracle must be explicitly independent of detector output")
    for key in ("author", "methodology", "reference"):
        if not isinstance(oracle_meta.get(key), str) or not oracle_meta[key].strip():
            raise ReplayError(f"oracle_metadata.{key} is required")

    events = read_jsonl(event_path, "source_events", events_spec["sha256"])
    oracle_rows = read_jsonl(oracle_path, "independent_oracle", oracle_spec["sha256"])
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
    coverage = ReplayCoverage()
    all_evaluations_in_session = True
    all_full_state = True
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
        all_evaluations_in_session &= session_start_ns <= now_ns < session_end_ns
        if not isinstance(quotes, list) or not isinstance(metrics, list):
            raise ReplayError(f"{delivery_id}: quotes and metrics must be arrays")
        # A source identity may be delivered more than once. Repeated deliveries
        # must carry the same immutable source payload; arrival metadata and the
        # processing clock are deliberately excluded from this fingerprint.
        source_payload = {
            key: value for key, value in event.items()
            if key not in {"delivery_id", "delivery_sequence", "now_ns", "event_class"}
        }
        try:
            fingerprint = hashlib.sha256(
                json.dumps(source_payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            ).hexdigest()
        except (ValueError, OverflowError, RecursionError) as exc:
            raise ReplayError(f"{delivery_id}: source payload is not finite canonical JSON") from exc
        duplicate = event_id in source_fingerprints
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
        expected_state = oracle.get(delivery_id)
        if expected_state is None:
            raise ReplayError(f"{delivery_id}: independent oracle row missing")
        all_full_state &= set(ACCEPTANCE_STATE_FIELDS).issubset(expected_state)
        fields = tuple(key for key in ACCEPTANCE_STATE_FIELDS if key in expected_state)
        actual_state = {key: actual.get(key) for key in fields}
        expected_projection = {key: expected_state[key] for key in fields}
        # Do not let Python boolean/numeric equivalence obscure a state mismatch.
        match = actual_state == expected_projection and all(
            type(actual_state[key]) is type(expected_projection[key])
            or (isinstance(actual_state[key], (int, float)) and not isinstance(actual_state[key], bool)
                and isinstance(expected_projection[key], (int, float)) and not isinstance(expected_projection[key], bool))
            for key in fields
        )
        coverage.observe(event, actual, duplicate=duplicate)
        comparisons.append({
            "source_event_id": event_id,
            "delivery_id": delivery_id,
            "delivery_sequence": delivery_sequence,
            "event_class": event_class,
            "match": match,
            "expected_state": expected_projection,
            "actual_state": actual_state,
        })

    if set(oracle) != seen_deliveries:
        raise ReplayError("oracle and delivery identities differ")
    mismatch_count = sum(not row["match"] for row in comparisons)
    missing_classes = sorted(REQUIRED_EVENT_CLASSES - coverage.witnesses.keys())
    coverage_match = (
        mismatch_count == 0 and not missing_classes and all_evaluations_in_session
        and all_full_state and expected_commit is not None
    )
    return {
        "schema_version": 1,
        "decision": "BATCH6_DETECTOR_REPLAY_MATCHED" if mismatch_count == 0 else "BATCH6_DETECTOR_REPLAY_MISMATCH",
        "detector_executed": True,
        "detector": "app.scanner.iv_skew_flip.early_move.IVEarlyMoveDetector",
        "evidence_kind": "captured_historical",
        "repository_commit": manifest["repository_commit"],
        "session_date": manifest["session_date"],
        "source_events_sha256": events_spec["sha256"].lower(),
        "independent_oracle_sha256": oracle_spec["sha256"].lower(),
        "expected_commit_matched": expected_commit is not None,
        "all_evaluations_in_declared_session": all_evaluations_in_session,
        "all_oracle_rows_cover_full_state": all_full_state,
        "observed_event_class_witnesses": dict(sorted(coverage.witnesses.items())),
        "missing_required_event_classes": missing_classes,
        "scoped_full_coverage_match": coverage_match,
        "provider_authenticity_verified": False,
        "independent_oracle_authenticity_verified": False,
        "historical_detector_replay_accepted": False,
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
    parser.add_argument("--require-acceptance-coverage", action="store_true",
                        help="require observed edge-class witnesses, full oracle fields, session and expected commit")
    parser.add_argument("--expected-commit", help="exact externally verified Git commit being replayed")
    args = parser.parse_args()
    try:
        report = execute_replay(Path(args.manifest), expected_commit=args.expected_commit)
    except (OSError, ValueError, TypeError, OverflowError, RecursionError) as exc:
        print(json.dumps({"status": "INVALID_OR_INCOMPLETE", "error": str(exc)}, indent=2), file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    if args.require_acceptance_coverage and not report["scoped_full_coverage_match"]:
        return 1
    return 0 if report["mismatched_events"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
