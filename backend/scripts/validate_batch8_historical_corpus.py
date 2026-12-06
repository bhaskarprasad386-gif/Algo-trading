#!/usr/bin/env python3
"""Fail-closed intake validator for Batch 8 historical options research corpora.

Offline and read-only: validates a manifest, CSV hashes, normalized market rows,
and independently authored event labels. It does not fetch data or run strategies.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any

MARKET_COLUMNS = {
    "timestamp", "underlying", "expiry", "expiry_class", "option_type",
    "strike", "spot", "bid", "ask", "ltp", "volume", "open_interest",
    "instrument_id", "source_event_id",
}
LABEL_COLUMNS = {"event_id", "label", "label_timestamp", "label_source"}
REQUIRED_COVERAGE = {("NIFTY", "WEEKLY"), ("BANKNIFTY", "MONTHLY")}


class CorpusError(ValueError):
    pass


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _timestamp(value: str, field: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError) as exc:
        raise CorpusError(f"{field} must be ISO-8601") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CorpusError(f"{field} must include a UTC offset")
    return parsed


def _number(
    row: dict[str, str], key: str, line: int, *, allow_zero: bool = True,
    allow_non_finite: bool = False,
) -> float:
    try:
        value = float(row[key])
    except (KeyError, TypeError, ValueError) as exc:
        raise CorpusError(f"market row {line}: {key} must be numeric") from exc
    if not math.isfinite(value):
        if allow_non_finite:
            return value
        raise CorpusError(f"market row {line}: {key} must be finite and non-negative")
    if value < 0 or (not allow_zero and value == 0):
        raise CorpusError(f"market row {line}: {key} must be finite and non-negative")
    return value


def _load_csv(path: Path, required: set[str], expected_rows: int, label: str) -> list[dict[str, str]]:
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            fields = set(reader.fieldnames or ())
            missing = required - fields
            if missing:
                raise CorpusError(f"{label} missing columns: {', '.join(sorted(missing))}")
            rows = list(reader)
    except OSError as exc:
        raise CorpusError(f"cannot read {label}: {exc}") from exc
    if len(rows) != expected_rows or not rows:
        raise CorpusError(f"{label} row_count mismatch or empty: expected {expected_rows}, got {len(rows)}")
    return rows


def _artifact(base: Path, item: dict[str, Any], label: str) -> Path:
    relative = item.get("path")
    expected_hash = item.get("sha256")
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise CorpusError(f"{label}.path must be a non-empty relative path")
    path = (base / relative).resolve()
    if base.resolve() not in path.parents:
        raise CorpusError(f"{label}.path escapes manifest directory")
    if not path.is_file():
        raise CorpusError(f"{label} file does not exist: {relative}")
    if not isinstance(expected_hash, str) or len(expected_hash) != 64:
        raise CorpusError(f"{label}.sha256 must be a full SHA-256 digest")
    actual = _sha256(path)
    if actual.lower() != expected_hash.lower():
        raise CorpusError(f"{label} SHA-256 mismatch")
    return path


def validate_manifest(manifest_path: str | Path) -> dict[str, Any]:
    manifest_file = Path(manifest_path).resolve()
    try:
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CorpusError(f"cannot read corpus manifest: {exc}") from exc
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        raise CorpusError("manifest schema_version must be integer 1")
    if isinstance(manifest.get("schema_version"), bool):
        raise CorpusError("manifest schema_version must be integer 1")
    source = manifest.get("provenance")
    if not isinstance(source, dict):
        raise CorpusError("provenance object is required")
    for key in ("provider", "source_reference", "acquired_at", "timezone", "license_or_usage_basis"):
        if not isinstance(source.get(key), str) or not source[key].strip():
            raise CorpusError(f"provenance.{key} is required")
    _timestamp(source["acquired_at"], "provenance.acquired_at")

    datasets = manifest.get("datasets")
    if not isinstance(datasets, list) or not datasets:
        raise CorpusError("datasets must be a non-empty array")
    seen_coverage: set[tuple[str, str]] = set()
    total_market_rows = 0
    market_event_ids: set[str] = set()
    for index, item in enumerate(datasets):
        label = f"datasets[{index}]"
        if not isinstance(item, dict):
            raise CorpusError(f"{label} must be an object")
        underlying = item.get("underlying")
        expiry_class = item.get("expiry_class")
        coverage = (underlying, expiry_class)
        if coverage not in REQUIRED_COVERAGE:
            raise CorpusError(f"{label} must cover NIFTY WEEKLY or BANKNIFTY MONTHLY only")
        if coverage in seen_coverage:
            raise CorpusError(f"duplicate dataset coverage: {underlying} {expiry_class}")
        seen_coverage.add(coverage)
        count = item.get("row_count")
        if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
            raise CorpusError(f"{label}.row_count must be a positive integer")
        path = _artifact(manifest_file.parent, item, label)
        rows = _load_csv(path, MARKET_COLUMNS, count, label)
        unique_rows: set[tuple[str, str, str, str]] = set()
        for line, row in enumerate(rows, start=2):
            if row["underlying"] != underlying or row["expiry_class"] != expiry_class:
                raise CorpusError(f"{label} row {line}: underlying/expiry_class disagrees with manifest")
            _timestamp(row["timestamp"], f"{label} row {line} timestamp")
            _timestamp(row["expiry"] + "T00:00:00+00:00", f"{label} row {line} expiry")
            if row["option_type"] not in {"CE", "PE"}:
                raise CorpusError(f"{label} row {line}: option_type must be CE or PE")
            _number(row, "strike", line, allow_zero=False)
            _number(row, "spot", line, allow_zero=False)
            bid, ask = _number(row, "bid", line, allow_non_finite=True), _number(row, "ask", line, allow_non_finite=True)
            _number(row, "ltp", line)
            _number(row, "volume", line)
            _number(row, "open_interest", line)
            if math.isfinite(bid) and math.isfinite(ask) and bid > 0 and ask > 0 and bid > ask:
                raise CorpusError(f"{label} row {line}: bid exceeds ask")
            for key in ("instrument_id", "source_event_id"):
                if not row[key].strip():
                    raise CorpusError(f"{label} row {line}: {key} is required")
            identity = (row["timestamp"], row["expiry"], row["option_type"], row["instrument_id"])
            if identity in unique_rows:
                raise CorpusError(f"{label} duplicate contract timestamp: {identity}")
            unique_rows.add(identity)
            market_event_ids.add(row["source_event_id"])
        total_market_rows += len(rows)

    if seen_coverage != REQUIRED_COVERAGE:
        missing = sorted(REQUIRED_COVERAGE - seen_coverage)
        raise CorpusError(f"required underlying/expiry coverage missing: {missing}")

    labels = manifest.get("labels")
    if not isinstance(labels, dict):
        raise CorpusError("independent labels object is required")
    if labels.get("independent_of_strategy") is not True:
        raise CorpusError("labels must be independently authored, not derived from strategy output")
    for key in ("labeler", "methodology", "version"):
        if not isinstance(labels.get(key), str) or not labels[key].strip():
            raise CorpusError(f"labels.{key} is required")
    label_count = labels.get("row_count")
    if isinstance(label_count, bool) or not isinstance(label_count, int) or label_count <= 0:
        raise CorpusError("labels.row_count must be a positive integer")
    label_path = _artifact(manifest_file.parent, labels, "labels")
    label_rows = _load_csv(label_path, LABEL_COLUMNS, label_count, "labels")
    seen_labels: set[str] = set()
    for line, row in enumerate(label_rows, start=2):
        if not row["event_id"].strip() or row["event_id"] in seen_labels:
            raise CorpusError(f"labels row {line}: event_id must be non-empty and unique")
        if not row["label"].strip() or not row["label_source"].strip():
            raise CorpusError(f"labels row {line}: label and label_source are required")
        _timestamp(row["label_timestamp"], f"labels row {line} label_timestamp")
        seen_labels.add(row["event_id"])
    matched = len(seen_labels & market_event_ids)
    if matched == 0:
        raise CorpusError("independent labels do not reference any market source_event_id")

    return {
        "decision": "CORPUS_ACCEPTED_FOR_OFFLINE_RESEARCH",
        "strategy_performance_claims": False,
        "datasets": len(datasets),
        "market_rows": total_market_rows,
        "independent_label_rows": len(label_rows),
        "matched_labeled_events": matched,
        "coverage": [f"{u}:{e}" for u, e in sorted(seen_coverage)],
        "read_only": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", help="path to the provenance-backed corpus manifest JSON")
    args = parser.parse_args()
    try:
        report = validate_manifest(args.manifest)
    except CorpusError as exc:
        parser.exit(2, f"CORPUS REJECTED: {exc}\n")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
