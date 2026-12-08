#!/usr/bin/env python3
"""Offline, cross-artifact Batch 10 release evidence gate.

Reuses the raw-evidence, market-integrity and approved-tolerance validators.
Binds the exact input bytes, runtime identity, and phase windows across them.
No VPS, broker, service, database, workload or live order operation occurs.
A passing result remains evidence for review, never production certification.
"""
from __future__ import annotations

import argparse
from datetime import timedelta
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys
import tempfile
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
PHASES = ("baseline", "pressure", "recovery")
SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"[0-9a-f]{64}")
MAX_BYTES = 32_000_000
IDENTITY_KEYS = {
    "deployed_sha", "checkout_sha", "host_id_sha256", "boot_id_sha256",
    "kernel", "main_pid", "start_monotonic_us", "restarts",
}


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


raw_validator = load_module("bundle_raw_validator", ROOT / "backend/scripts/validate_batch10_raw_evidence.py")
performance_validator = load_module("bundle_performance_validator", ROOT / "backend/scripts/validate_analytics_vps_certification.py")
probe = load_module("bundle_market_probe", ROOT / "deploy/market-hours-integrity-probe.py")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def hash_bytes(raw):
    return hashlib.sha256(raw).hexdigest()


def read_bytes(path):
    require(path.is_file(), "evidence input must be a regular file")
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    require(0 < len(raw) <= MAX_BYTES, "missing or oversized evidence input")
    return raw


def parse_json(raw):
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate JSON key in evidence")
            result[key] = value
        return result

    def invalid_constant(value):
        raise ValueError("non-finite JSON constant in evidence")

    data = json.loads(raw, object_pairs_hook=unique_pairs, parse_constant=invalid_constant)
    require(isinstance(data, dict), "evidence must be a JSON object")
    return data


def read_bound(root, phase, field):
    rel = phase.get(field)
    require(isinstance(rel, str) and rel and not Path(rel).is_absolute(),
            f"{field} must specify a relative raw artifact path")
    matches = [item for item in phase["raw_artifacts"] if item["path"] == rel]
    require(len(matches) == 1, f"{field} is not uniquely bound in the raw artifact inventory")
    item = matches[0]
    path = (root / rel).resolve(strict=True)
    require(root in path.parents, f"{field} escapes evidence root")
    raw = read_bytes(path)
    require(len(raw) == item["size_bytes"] and hash_bytes(raw) == item["sha256"],
            f"{field} bytes do not match raw artifact inventory")
    return raw


def canonical_json(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def identity_equal(actual, expected, expected_sha, field):
    require(isinstance(actual, dict) and set(actual) == IDENTITY_KEYS
            and probe.valid_identity(actual, expected_sha)
            and canonical_json(actual) == canonical_json(expected),
            f"{field} runtime identity mismatch")


def verify_snapshot_shape(snapshot, template, label):
    if isinstance(template, dict):
        require(isinstance(snapshot, dict) and set(snapshot) == set(template),
                f"{label} missing/malformed collector snapshot inventory")
        for key, child in template.items():
            verify_snapshot_shape(snapshot[key], child, label)
    elif type(template) is bool:
        require(type(snapshot) is bool, f"{label} malformed collector boolean")
    else:
        require(snapshot is None or type(snapshot) in (int, float, str, bool),
                f"{label} malformed collector scalar")


def timestamp(value, label):
    return raw_validator.timestamp(value, label)


def validate_bundle(manifest_path, evidence_root, approved_policy, expected_sha, expected_policy_sha256):
    require(isinstance(expected_sha, str) and SHA.fullmatch(expected_sha),
            "expected release must be a full lowercase Git SHA")
    require(isinstance(expected_policy_sha256, str) and DIGEST.fullmatch(expected_policy_sha256),
            "independent approved-policy SHA-256 is required")
    root = Path(evidence_root).resolve(strict=True)
    manifest_raw = read_bytes(Path(manifest_path))
    policy_raw = read_bytes(Path(approved_policy))
    require(hash_bytes(policy_raw) == expected_policy_sha256,
            "approved policy bytes differ from independently supplied digest")
    manifest = parse_json(manifest_raw)
    policy = parse_json(policy_raw)
    require(manifest.get("approved_policy_sha256") == expected_policy_sha256,
            "manifest policy digest differs from independent approval")
    require(type(manifest.get("release_bundle_version")) is int and manifest["release_bundle_version"] == 1,
            "release_bundle_version must be integer 1")
    phases = manifest.get("phases")
    require(isinstance(phases, dict) and set(phases) == set(PHASES), "three exact phases required")
    expected_snapshot = probe.extract({})
    expected_checks = set(expected_snapshot["checks"])
    expected_collector = probe.collector_sha256()
    file_hashes = set()
    phase_bindings = {}
    market_paths = []
    performance = {}
    expected_identity = None

    # Snapshot the pinned six observation files and the approved policy in a
    # private local temp directory. Validators operate on these exact bytes,
    # even if an operator concurrently replaces an input path later.
    with tempfile.TemporaryDirectory(prefix="batch10-bundle-") as temp:
        snapshots = Path(temp)
        policy_path = snapshots / "policy.json"
        policy_path.write_bytes(policy_raw)
        raw_report = raw_validator.validate_manifest(manifest, root, policy_path)
        for name in PHASES:
            phase = phases[name]
            market_raw = read_bound(root, phase, "market_observation_path")
            perf_raw = read_bound(root, phase, "performance_observation_path")
            for raw in (market_raw, perf_raw):
                digest = hash_bytes(raw)
                require(digest not in file_hashes, "reused observation bytes")
                file_hashes.add(digest)
            market = parse_json(market_raw)
            perf = parse_json(perf_raw)
            require(market.get("evidence_kind") == "market_hours_integrity_observation"
                    and type(market.get("schema_version")) is int
                    and market["schema_version"] == probe.SCHEMA_VERSION
                    and market.get("phase") == name and market.get("expected_sha") == expected_sha
                    and market.get("collector_sha256") == expected_collector,
                    f"{name} market observation revision/phase mismatch")
            require(type(market.get("requested_duration_seconds")) is int
                    and market["requested_duration_seconds"] == 900
                    and type(market.get("interval_seconds")) is int
                    and market["interval_seconds"] == 15, f"{name} must use locked 900s/15s observation")
            identity = market.get("identity_start")
            require(isinstance(identity, dict) and set(identity) == IDENTITY_KEYS
                    and probe.valid_identity(identity, expected_sha),
                    f"{name} invalid market runtime identity")
            identity_equal(market.get("identity_end"), identity, expected_sha, f"{name} market end")
            if expected_identity is None:
                expected_identity = identity
            else:
                identity_equal(identity, expected_identity, expected_sha, f"{name} cross-phase")
            started = timestamp(market.get("started_at"), f"{name} market start")
            ended = timestamp(market.get("ended_at"), f"{name} market end")
            local_start, local_end = (t.astimezone(ZoneInfo("Asia/Kolkata")) for t in (started, ended))
            require(local_start.date() == local_end.date(), f"{name} market session date changed")
            session = local_start.date().isoformat() + "/NSE_OPEN"
            # Exact instant equality (UTC or IST representation is allowed).
            require(timestamp(phase.get("started_at"), f"{name} raw start") == started
                    and timestamp(phase.get("ended_at"), f"{name} raw end") == ended,
                    f"{name} raw/market phase window mismatch")
            require(timestamp(perf.get("captured_at"), f"{name} performance start") == started
                    and timestamp(perf.get("ended_at"), f"{name} performance end") == ended,
                    f"{name} performance/market phase window mismatch")
            duration = perf.get("duration_seconds")
            require(type(duration) in (int, float) and probe.number(duration) is not None
                    and 900 <= duration <= 915 and timedelta(seconds=duration) == ended - started,
                    f"{name} performance duration differs from phase window")

            observed_duration = probe.number(market.get("duration_seconds"))
            require(observed_duration is not None and 900 <= observed_duration <= 915,
                    f"{name} market duration exceeds the locked observation window")

            for source, data in (("raw", phase), ("performance", perf)):
                require(data.get("commit_sha") == expected_sha
                        and data.get("host_id") == identity["host_id_sha256"]
                        and data.get("kernel") == identity["kernel"]
                        and data.get("market_session") == session
                        and data.get("python") == phase["python"],
                        f"{name} {source} release/host/session identity mismatch")
                identity_equal(data.get("runtime_identity_start"), identity, expected_sha, f"{name} {source} start")
                identity_equal(data.get("runtime_identity_end"), identity, expected_sha, f"{name} {source} end")
            require(perf.get("phase") == name, f"{name} performance phase mismatch")
            isolation = perf.get("isolation")
            producer = isolation.get("producer_identity") if isinstance(isolation, dict) else None
            require(isinstance(producer, dict) and type(producer.get("pid")) is int
                    and producer["pid"] == identity["main_pid"],
                    f"{name} analytics producer PID differs from captured service")

            rows = market.get("samples")
            require(isinstance(rows, list) and 1 <= len(rows) <= 362, f"{name} invalid market sample list")
            for row in rows:
                require(isinstance(row, dict) and "error" in row, f"{name} invalid market sample")
                if row["error"] is not None:
                    require(isinstance(row["error"], str) and bool(row["error"]),
                            f"{name} malformed sample error")
                    continue  # collector comparator will fail the incomplete observation.
                snap = row.get("snapshot")
                checks = snap.get("checks") if isinstance(snap, dict) else None
                require(isinstance(checks, dict) and set(checks) == expected_checks
                        and all(type(value) is bool for value in checks.values()),
                        f"{name} missing/malformed collector check inventory")
                verify_snapshot_shape(snap, expected_snapshot, name)
                counter_groups = [
                    {key: snap["feed"][key] for key in probe.FEED_COUNTERS},
                    snap["state_counters"], snap["journal"]["counters"],
                    *(lane["counters"] for lane in snap["lanes"].values()),
                    *(callback["counters"] for callback in snap["callbacks"].values()),
                    *(chain[kind]["counters"] for chain in snap["chains"].values()
                      for kind in ("sampler", "consumer")),
                ]
                require(all(value is None or probe.count(value) is not None
                            for group in counter_groups for value in group.values()),
                        f"{name} malformed collector counter")

            market_path = snapshots / f"{name}-market.json"
            perf_path = snapshots / f"{name}-performance.json"
            market_path.write_bytes(market_raw)
            perf_path.write_bytes(perf_raw)
            market_paths.append(market_path)
            performance[name] = performance_validator.load_phase(str(perf_path), name)
            # The locked option denominator is not an owner-adjustable tolerance.
            require(performance[name]["metrics"]["scanner"]["option_quote_total"] == 48,
                    f"{name} performance option scope differs from 48 contracts")
            phase_bindings[name] = {
                "market_sha256": hash_bytes(market_raw), "performance_sha256": hash_bytes(perf_raw),
                "started_at": market["started_at"], "ended_at": market["ended_at"],
            }

        market_report = probe.compare_captures(market_paths, expected_sha)
        performance_report = performance_validator.validate(performance, policy)

    passed = market_report["observation_complete"] is True and performance_report["passed"] is True
    return {
        "schema_version": 1,
        "classification": "BATCH10_RELEASE_EVIDENCE_BUNDLE",
        "passed": passed,
        "production_certified": False,
        "production_latency_certified": False,
        "certification_decision": "OBSERVED — NOT CERTIFIED",
        "expected_sha": expected_sha,
        "approved_policy_sha256": expected_policy_sha256,
        "manifest_sha256": hash_bytes(manifest_raw),
        "collector_sha256": expected_collector,
        "runtime_identity": expected_identity,
        "phase_bindings": phase_bindings,
        "raw_integrity": raw_report,
        "market_integrity": market_report,
        "approved_tolerance_comparison": performance_report,
        "owner_approval_authenticity_verified": False,
        "metric_sample_values_recomputed_from_raw": False,
        "note": ("Cross-artifact consistency, not signed attestation. Independent workload, "
                 "metric provenance and owner review remain necessary."),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--evidence-root", required=True)
    parser.add_argument("--approved-policy", required=True)
    parser.add_argument("--expected-sha", required=True)
    parser.add_argument("--expected-policy-sha256", required=True)
    args = parser.parse_args()
    try:
        report = validate_bundle(args.manifest, args.evidence_root, args.approved_policy,
                                 args.expected_sha, args.expected_policy_sha256)
        print(json.dumps(report, sort_keys=True, indent=2, allow_nan=False))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError, IndexError) as exc:
        print(json.dumps({"status": "INVALID_OR_INCOMPLETE", "error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
