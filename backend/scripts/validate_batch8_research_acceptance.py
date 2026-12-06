#!/usr/bin/env python3
"""Owner-policy-gated Batch 8 research acceptance; offline and read-only.

The existing corpus intake validator remains the first gate. This stricter gate
checks completeness against a policy frozen in the manifest before review.
"""
from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import json
import math
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from validate_batch8_historical_corpus import (
    CorpusError, _timestamp, validate_manifest,
)

POLICY_REQUIRED = {
    "policy_version", "approved_by", "approved_at", "approver_key_id", "approval_signature",
    "min_sessions_per_underlying_expiry", "min_source_rows_per_underlying_expiry",
    "min_distinct_contracts_per_underlying_expiry", "min_matched_labels",
    "min_matched_label_ratio", "max_missing_invalid_quote_fraction",
    "required_label_classes", "min_label_class_count",
    "label_horizon_seconds", "fit_or_select_parameters",
}


def _positive_int(value: Any, field: str, *, allow_zero: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < (0 if allow_zero else 1):
        raise CorpusError(f"research_policy.{field} must be an {'non-negative' if allow_zero else 'positive'} integer")
    return value


def _fraction(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CorpusError(f"research_policy.{field} must be a number in [0, 1]")
    result = float(value)
    if not math.isfinite(result) or not 0 <= result <= 1:
        raise CorpusError(f"research_policy.{field} must be a number in [0, 1]")
    return result


def _validate_policy(policy: Any) -> dict[str, Any]:
    if not isinstance(policy, dict):
        raise CorpusError("research_policy object is required for strict acceptance")
    missing = POLICY_REQUIRED - set(policy)
    if missing:
        raise CorpusError(f"research_policy missing fields: {', '.join(sorted(missing))}")
    for key in ("policy_version", "approved_by"):
        if not isinstance(policy[key], str) or not policy[key].strip():
            raise CorpusError(f"research_policy.{key} is required")
    _timestamp(policy["approved_at"], "research_policy.approved_at")
    for key in ("approver_key_id", "approval_signature"):
        if not isinstance(policy[key], str) or not policy[key].strip():
            raise CorpusError(f"research_policy.{key} is required")
    for key in (
        "min_sessions_per_underlying_expiry",
        "min_source_rows_per_underlying_expiry",
        "min_distinct_contracts_per_underlying_expiry",
        "min_matched_labels", "min_label_class_count", "label_horizon_seconds",
    ):
        _positive_int(policy[key], key)
    _fraction(policy["min_matched_label_ratio"], "min_matched_label_ratio")
    _fraction(policy["max_missing_invalid_quote_fraction"], "max_missing_invalid_quote_fraction")
    classes = policy["required_label_classes"]
    if not isinstance(classes, list) or not classes or any(
        not isinstance(item, str) or not item.strip() for item in classes
    ) or len(set(classes)) != len(classes):
        raise CorpusError("research_policy.required_label_classes must be a non-empty unique string array")
    if not isinstance(policy["fit_or_select_parameters"], bool):
        raise CorpusError("research_policy.fit_or_select_parameters must be boolean")
    if policy["fit_or_select_parameters"]:
        windows = policy.get("chronological_splits")
        if not isinstance(windows, dict) or set(windows) != {"train", "validation", "test"}:
            raise CorpusError("research_policy.chronological_splits must define train, validation and test")
        parsed = []
        for name in ("train", "validation", "test"):
            item = windows[name]
            if not isinstance(item, dict) or set(item) != {"start", "end"}:
                raise CorpusError(f"chronological_splits.{name} must contain start and end")
            start = _timestamp(item["start"], f"chronological_splits.{name}.start")
            end = _timestamp(item["end"], f"chronological_splits.{name}.end")
            if start >= end:
                raise CorpusError(f"chronological_splits.{name} start must precede end")
            parsed.append((name, start, end))
        for previous, current in zip(parsed, parsed[1:]):
            if previous[2] >= current[1]:
                raise CorpusError("chronological train/validation/test windows must be ordered and non-overlapping")
        embargo = policy.get("embargo_seconds")
        _positive_int(embargo, "embargo_seconds", allow_zero=True)
        if parsed[0][2] + __import__("datetime").timedelta(seconds=embargo) > parsed[1][1]:
            raise CorpusError("train/validation split violates declared embargo")
        if parsed[1][2] + __import__("datetime").timedelta(seconds=embargo) > parsed[2][1]:
            raise CorpusError("validation/test split violates declared embargo")
    return policy


def validate_research_acceptance(
    manifest_path: str | Path,
    trusted_approver_public_key_path: str | Path,
    trusted_approver_key_id: str,
) -> dict[str, Any]:
    path = Path(manifest_path).resolve()
    intake = validate_manifest(path)
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CorpusError(f"cannot reread manifest: {exc}") from exc
    policy = _validate_policy(manifest.get("research_policy"))
    # The acceptance thresholds must be fixed before this corpus is acquired.
    # A hash of a policy embedded beside the data is only an integrity digest;
    # it is not proof of approval or of pre-registration.
    approved_at = _timestamp(policy["approved_at"], "research_policy.approved_at")
    acquired_at = _timestamp(manifest["provenance"]["acquired_at"], "provenance.acquired_at")
    if approved_at >= acquired_at:
        raise CorpusError(
            "research_policy.approved_at must be strictly earlier than provenance.acquired_at; "
            "post-acquisition policy changes are not pre-registered acceptance"
        )
    if not isinstance(trusted_approver_key_id, str) or not trusted_approver_key_id.strip():
        raise CorpusError("trusted approver key id must be supplied out-of-band")
    if policy["approver_key_id"] != trusted_approver_key_id:
        raise CorpusError("research policy approver_key_id does not match trusted key id")
    signed_policy = {key: value for key, value in policy.items() if key != "approval_signature"}
    signed_bytes = json.dumps(
        signed_policy, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    try:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
        public_key = serialization.load_pem_public_key(
            Path(trusted_approver_public_key_path).read_bytes()
        )
        if not isinstance(public_key, Ed25519PublicKey):
            raise CorpusError("trusted approver public key must be Ed25519 PEM")
        signature = base64.b64decode(policy["approval_signature"], validate=True)
        public_key.verify(signature, signed_bytes)
    except (OSError, ValueError, TypeError, binascii.Error) as exc:
        raise CorpusError(f"research policy approval signature is invalid: {exc}") from exc
    except Exception as exc:
        # InvalidSignature is intentionally converted to a fail-closed policy error.
        raise CorpusError(f"research policy approval signature verification failed: {exc}") from exc
    policy_bytes = json.dumps(policy, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    policy_hash = hashlib.sha256(policy_bytes).hexdigest()

    import csv
    groups: dict[tuple[str, str], dict[str, Any]] = defaultdict(lambda: {
        "sessions": set(), "rows": 0, "contracts": set(), "pairs": defaultdict(set),
        "invalid_quotes": 0,
    })
    event_times: dict[str, datetime] = {}
    for item in manifest["datasets"]:
        target = groups[(item["underlying"], item["expiry_class"])]
        csv_path = (path.parent / item["path"]).resolve()
        with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                stamp = _timestamp(row["timestamp"], "market timestamp")
                expiry = row["expiry"]
                strike = float(row["strike"])
                target["sessions"].add(stamp.date().isoformat())
                target["rows"] += 1
                target["contracts"].add(row["instrument_id"])
                target["pairs"][(stamp.isoformat(), expiry, strike)].add(row["option_type"])
                try:
                    bid, ask = float(row["bid"]), float(row["ask"])
                except (TypeError, ValueError):
                    bid = ask = float("nan")
                if not math.isfinite(bid) or not math.isfinite(ask) or bid <= 0 or ask <= 0:
                    target["invalid_quotes"] += 1
                source_event_id = row["source_event_id"]
                if source_event_id in event_times:
                    raise CorpusError(f"duplicate source_event_id across datasets: {source_event_id}")
                event_times[source_event_id] = stamp

    for key, stats in groups.items():
        # Check pair integrity before aggregate minima so a one-sided contract
        # reports the actionable defect rather than only a downstream row count.
        missing_pairs = [pair for pair, sides in stats["pairs"].items() if sides != {"CE", "PE"}]
        if missing_pairs:
            raise CorpusError(f"{key}: CE/PE pair coverage missing for {len(missing_pairs)} contract-time keys")
        if len(stats["sessions"]) < policy["min_sessions_per_underlying_expiry"]:
            raise CorpusError(f"{key}: insufficient sessions ({len(stats['sessions'])})")
        if stats["rows"] < policy["min_source_rows_per_underlying_expiry"]:
            raise CorpusError(f"{key}: insufficient source rows ({stats['rows']})")
        if len(stats["contracts"]) < policy["min_distinct_contracts_per_underlying_expiry"]:
            raise CorpusError(f"{key}: insufficient distinct contracts ({len(stats['contracts'])})")
        invalid_fraction = stats["invalid_quotes"] / stats["rows"]
        if invalid_fraction > policy["max_missing_invalid_quote_fraction"]:
            raise CorpusError(f"{key}: missing/invalid quote fraction {invalid_fraction:.6f} exceeds policy")

    labels = manifest["labels"]
    label_path = (path.parent / labels["path"]).resolve()
    with label_path.open("r", encoding="utf-8-sig", newline="") as handle:
        label_rows = list(csv.DictReader(handle))
    matched_rows = []
    counts = Counter()
    horizon = policy["label_horizon_seconds"]
    from datetime import timedelta
    for row in label_rows:
        event_id = row["event_id"]
        source_time = event_times.get(event_id)
        if source_time is None:
            continue
        label_time = _timestamp(row["label_timestamp"], "label timestamp")
        if label_time < source_time or (label_time - source_time).total_seconds() > horizon:
            continue
        matched_rows.append(row)
        counts[row["label"]] += 1
    ratio = len(matched_rows) / len(label_rows) if label_rows else 0.0
    if len(matched_rows) < policy["min_matched_labels"]:
        raise CorpusError(f"matched independent labels below policy ({len(matched_rows)})")
    if ratio < policy["min_matched_label_ratio"]:
        raise CorpusError(f"matched-label ratio {ratio:.6f} below policy")
    for label_class in policy["required_label_classes"]:
        if counts[label_class] < policy["min_label_class_count"]:
            raise CorpusError(f"label class {label_class!r} below required representation")

    if policy["fit_or_select_parameters"]:
        windows = policy["chronological_splits"]
        for row in matched_rows:
            stamp = _timestamp(row["label_timestamp"], "label timestamp")
            memberships = sum(
                _timestamp(window["start"], "split start") <= stamp < _timestamp(window["end"], "split end")
                for window in windows.values()
            )
            if memberships != 1:
                raise CorpusError("every matched label must belong to exactly one chronological split")

    return {
        "decision": "RESEARCH_ACCEPTANCE_PASSED",
        "intake_decision": intake["decision"],
        "policy": policy,
        "policy_sha256": policy_hash,
        "policy_preregistered_before_acquisition": True,
        "policy_approval_signature_verified": True,
        "trusted_approver_key_id": trusted_approver_key_id,
        "policy_approved_at": approved_at.isoformat(),
        "corpus_acquired_at": acquired_at.isoformat(),
        "per_underlying_expiry": {
            f"{key[0]}:{key[1]}": {
                "sessions": len(value["sessions"]), "source_rows": value["rows"],
                "distinct_contracts": len(value["contracts"]),
                "complete_ce_pe_pairs": len(value["pairs"]),
                "invalid_quote_fraction": value["invalid_quotes"] / value["rows"],
            } for key, value in sorted(groups.items())
        },
        "matched_independent_labels": len(matched_rows),
        "matched_label_ratio": ratio,
        "label_class_counts": dict(sorted(counts.items())),
        "strategy_performance_claims": False,
        "read_only": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest")
    parser.add_argument("--trusted-approver-public-key", required=True)
    parser.add_argument("--trusted-approver-key-id", required=True)
    args = parser.parse_args()
    try:
        report = validate_research_acceptance(
            args.manifest, args.trusted_approver_public_key, args.trusted_approver_key_id
        )
    except CorpusError as exc:
        parser.exit(2, f"RESEARCH ACCEPTANCE REJECTED: {exc}\n")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
