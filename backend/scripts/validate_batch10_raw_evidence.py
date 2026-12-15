#!/usr/bin/env python3
"""Offline verifier for raw Batch 10 VPS evidence manifests.

This validates evidence integrity and measurement timelines only. It never
collects host data, probes services, applies pressure, or certifies production.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import math
import json
from pathlib import Path
import re
import sys
from typing import Any

PHASES = ("baseline", "pressure", "recovery")
IDENTITY = ("commit_sha", "host_id", "kernel", "python", "market_session")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def fail(message: str) -> None:
    raise ValueError(message)


def timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        fail(f"{field} must be an ISO-8601 timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field} must be a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        fail(f"{field} must include an explicit UTC offset")
    return parsed


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def positive_number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)) or value <= 0:
        fail(f"{field} must be a positive number")
    return float(value)


def validate_manifest(manifest: dict[str, Any], evidence_root: Path,
                      approved_policy: Path | None = None) -> dict[str, Any]:
    if type(manifest.get("schema_version")) is not int or manifest["schema_version"] != 1:
        fail("schema_version must be integer 1")
    if manifest.get("evidence_kind") != "captured_vps_raw_evidence":
        fail("evidence_kind must be captured_vps_raw_evidence")
    collector = manifest.get("collector")
    if not isinstance(collector, dict):
        fail("collector identity is required")
    for key in ("name", "version", "command"):
        if not isinstance(collector.get(key), str) or not collector[key].strip():
            fail(f"collector.{key} must be a non-empty string")
    config_digest = collector.get("config_sha256")
    if not isinstance(config_digest, str) or not SHA256_RE.fullmatch(config_digest):
        fail("collector.config_sha256 must be a lowercase SHA-256 digest")

    policy_digest = manifest.get("approved_policy_sha256")
    if not isinstance(policy_digest, str) or not SHA256_RE.fullmatch(policy_digest):
        fail("approved_policy_sha256 must be a lowercase SHA-256 digest")
    if approved_policy is None:
        fail("approved policy file is required to authenticate approved_policy_sha256")
    if not approved_policy.is_file() or sha256_file(approved_policy) != policy_digest:
        fail("approved policy file is missing or its SHA-256 does not match manifest")

    phases = manifest.get("phases")
    if not isinstance(phases, dict) or set(phases) != set(PHASES):
        fail("phases must contain exactly baseline, pressure and recovery")
    windows: list[tuple[str, float, float]] = []
    common_identity: tuple[Any, ...] | None = None
    raw_count = 0
    sample_count = 0
    expected_metric_names: set[str] | None = None
    expected_metric_intervals: dict[str, float] = {}
    seen_artifact_paths: set[Path] = set()
    seen_artifact_inodes: set[tuple[int, int]] = set()

    root = evidence_root.resolve(strict=True)
    for name in PHASES:
        phase = phases[name]
        if not isinstance(phase, dict):
            fail(f"{name} must be an object")
        for field in IDENTITY:
            value = phase.get(field)
            if not isinstance(value, str) or not value.strip():
                fail(f"{name}.{field} must be a non-empty string")
        commit = phase["commit_sha"]
        if len(commit) not in (40, 64) or any(c not in "0123456789abcdefABCDEF" for c in commit):
            fail(f"{name}.commit_sha must be a full hexadecimal commit ID")
        identity = tuple(phase[field] for field in IDENTITY)
        if common_identity is None:
            common_identity = identity
        elif identity != common_identity:
            fail(f"phase identity differs from baseline in {name}")

        started = timestamp(phase.get("started_at"), f"{name}.started_at")
        ended = timestamp(phase.get("ended_at"), f"{name}.ended_at")
        if started.utcoffset() != ended.utcoffset() or ended <= started:
            fail(f"{name} phase timestamps must have same offset and end after start")
        duration = (ended - started).total_seconds()
        if duration < 900:
            fail(f"{name} observation must be at least 900 seconds")
        windows.append((name, started.timestamp(), ended.timestamp()))

        artifacts = phase.get("raw_artifacts")
        if not isinstance(artifacts, list) or not artifacts:
            fail(f"{name}.raw_artifacts must be a non-empty array")
        for index, artifact in enumerate(artifacts):
            field = f"{name}.raw_artifacts[{index}]"
            if not isinstance(artifact, dict):
                fail(f"{field} must be an object")
            rel = artifact.get("path")
            if not isinstance(rel, str) or not rel.strip() or Path(rel).is_absolute():
                fail(f"{field}.path must be a relative path")
            candidate = (root / rel).resolve(strict=True)
            if candidate != root and root not in candidate.parents:
                fail(f"{field}.path escapes evidence root")
            if not candidate.is_file():
                fail(f"{field}.path must reference a regular file")
            stat = candidate.stat()
            inode = stat.st_dev, stat.st_ino
            if candidate in seen_artifact_paths or inode in seen_artifact_inodes:
                fail(f"{field}.path reuses a raw artifact within or across phases")
            seen_artifact_paths.add(candidate)
            seen_artifact_inodes.add(inode)
            size = artifact.get("size_bytes")
            if type(size) is not int or size <= 0 or stat.st_size != size:
                fail(f"{field}.size_bytes must match a non-empty raw artifact")
            digest = artifact.get("sha256")
            if not isinstance(digest, str) or not SHA256_RE.fullmatch(digest):
                fail(f"{field}.sha256 must be a lowercase SHA-256 digest")
            if sha256_file(candidate) != digest:
                fail(f"{field} SHA-256 mismatch")
            raw_count += 1

        metrics = phase.get("metrics")
        if not isinstance(metrics, list) or not metrics:
            fail(f"{name}.metrics must be a non-empty array")
        seen_names: set[str] = set()
        for metric_index, metric in enumerate(metrics):
            field = f"{name}.metrics[{metric_index}]"
            if not isinstance(metric, dict):
                fail(f"{field} must be an object")
            metric_name = metric.get("name")
            if not isinstance(metric_name, str) or not metric_name.strip() or metric_name in seen_names:
                fail(f"{field}.name must be non-empty and unique within phase")
            seen_names.add(metric_name)
            interval = positive_number(metric.get("sampling_interval_seconds"), f"{field}.sampling_interval_seconds")
            prior_interval = expected_metric_intervals.setdefault(metric_name, interval)
            if interval != prior_interval:
                fail(f"{field} sampling interval differs from baseline")
            samples = metric.get("samples")
            if not isinstance(samples, list) or len(samples) < 2:
                fail(f"{field}.samples must contain at least two observations")
            for sample_index, sample in enumerate(samples):
                sample_field = f"{field}.samples[{sample_index}]"
                if not isinstance(sample, dict):
                    fail(f"{sample_field} must be an object")
                value = sample.get("value")
                if (isinstance(value, bool) or not isinstance(value, (int, float))
                        or not math.isfinite(float(value))):
                    fail(f"{sample_field}.value must be a finite number")
            times = [timestamp(item.get("timestamp"),
                               f"{field}.samples[{i}].timestamp")
                     for i, item in enumerate(samples)]
            if any(t.utcoffset() != started.utcoffset() for t in times):
                fail(f"{field} sample timestamps must use phase UTC offset")
            if any(b <= a for a, b in zip(times, times[1:])):
                fail(f"{field} sample timestamps must be strictly increasing")
            if times[0] < started or times[-1] > ended:
                fail(f"{field} samples must fall within phase window")
            # A dense burst at the beginning is not evidence for the full
            # 15-minute phase. Require sampling to reach both phase edges.
            edge_tolerance = interval * 1.5
            if ((times[0] - started).total_seconds() > edge_tolerance
                    or (ended - times[-1]).total_seconds() > edge_tolerance):
                fail(f"{field} samples do not cover the full phase window")
            for a, b in zip(times, times[1:]):
                gap = (b - a).total_seconds()
                if gap > interval * 1.5:
                    fail(f"{field} has a sample gap beyond 1.5x declared interval")
            declared_count = metric.get("sample_count")
            if type(declared_count) is not int or declared_count != len(samples):
                fail(f"{field}.sample_count must equal actual sample count")
            sample_count += len(samples)

        if expected_metric_names is None:
            expected_metric_names = set(seen_names)
        elif seen_names != expected_metric_names:
            missing = sorted(expected_metric_names - seen_names)
            unexpected = sorted(seen_names - expected_metric_names)
            fail(f"{name} metric set differs from baseline; missing={missing}, unexpected={unexpected}")

    for previous, current in zip(windows, windows[1:]):
        if current[1] < previous[2]:
            fail(f"phase windows overlap or are out of order: {previous[0]} then {current[0]}")

    return {
        "schema_version": 1,
        "classification": "BATCH10_RAW_EVIDENCE_INTEGRITY",
        "valid": True,
        "production_latency_certified": False,
        "certification_decision": "OBSERVED — NOT CERTIFIED",
        "identity": dict(zip(IDENTITY, common_identity or ())),
        "phase_durations_seconds": {
            name: round(end - start, 3) for name, start, end in windows
        },
        "raw_artifact_count": raw_count,
        "metric_sample_count": sample_count,
        "approved_policy_sha256": policy_digest,
        "approved_policy_bytes_verified": True,
        "owner_approval_authenticity_verified": False,
        "metric_sample_values_recomputed_from_raw": False,
        "note": "Integrity validation is not performance acceptance or production certification.",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--evidence-root", required=True)
    parser.add_argument("--approved-policy", required=True)
    args = parser.parse_args()
    try:
        manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            raise ValueError("manifest must be a JSON object")
        report = validate_manifest(
            manifest, Path(args.evidence_root),
            Path(args.approved_policy) if args.approved_policy else None,
        )
    except (OSError, ValueError, OverflowError, TypeError) as exc:
        print(json.dumps({"status": "INVALID_OR_INCOMPLETE", "error": str(exc)}, indent=2), file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
