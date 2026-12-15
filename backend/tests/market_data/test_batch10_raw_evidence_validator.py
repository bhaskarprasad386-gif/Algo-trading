import hashlib
import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "validate_batch10_raw_evidence.py"
SPEC = importlib.util.spec_from_file_location("batch10_raw_evidence", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def _fixture(tmp_path):
    root = tmp_path / "evidence"
    root.mkdir()
    phases = {}
    origin = datetime(2026, 12, 1, tzinfo=timezone.utc)
    for index, name in enumerate(("baseline", "pressure", "recovery")):
        raw = root / f"{name}.jsonl"
        raw.write_text(json.dumps({"phase": name}) + "\\n", encoding="utf-8")
        digest = hashlib.sha256(raw.read_bytes()).hexdigest()
        start = origin + timedelta(seconds=index * 900)
        end = start + timedelta(seconds=900)
        phases[name] = {
            "commit_sha": "a" * 40,
            "host_id": "vps-host-01",
            "kernel": "6.8.0",
            "python": "3.12.1",
            "market_session": "NSE_CLOSED",
            "started_at": start.isoformat(),
            "ended_at": end.isoformat(),
            "raw_artifacts": [{
                "path": raw.name,
                "size_bytes": raw.stat().st_size,
                "sha256": digest,
            }],
            "metrics": [{
                "name": "feed.ticks_received",
                "sampling_interval_seconds": 60,
                "sample_count": 14,
                "samples": [
                    {"timestamp": (start + timedelta(seconds=offset)).isoformat(), "value": index}
                    for index, offset in enumerate(range(60, 841, 60))
                ],
            }],
        }
    policy = root / "approved-tolerances.json"
    policy.write_text(json.dumps({"policy_version": "owner-approved-v1"}), encoding="utf-8")
    policy_digest = hashlib.sha256(policy.read_bytes()).hexdigest()
    manifest = {
        "schema_version": 1,
        "evidence_kind": "captured_vps_raw_evidence",
        "collector": {
            "name": "vps-evidence-collector",
            "version": "1.0.0",
            "command": "collector --phase all",
            "config_sha256": "b" * 64,
        },
        "approved_policy_sha256": policy_digest,
        "phases": phases,
    }
    return root, manifest, policy


def test_accepts_integral_raw_evidence_but_never_certifies(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    report = MODULE.validate_manifest(manifest, root, policy)
    assert report["valid"] is True
    assert report["raw_artifact_count"] == 3
    assert report["metric_sample_count"] == 42
    assert report["production_latency_certified"] is False
    assert report["certification_decision"] == "OBSERVED — NOT CERTIFIED"


def test_rejects_raw_artifact_hash_mismatch(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    (root / "baseline.jsonl").write_text('{"tampered":true}\\n', encoding="utf-8")
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "size_bytes" in str(exc) or "SHA-256" in str(exc)
    else:
        raise AssertionError("tampered raw artifact was accepted")


def test_rejects_phase_host_identity_change(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    manifest["phases"]["pressure"]["host_id"] = "different-host"
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "identity differs" in str(exc)
    else:
        raise AssertionError("cross-host phases were accepted")


def test_rejects_phase_shorter_than_fifteen_minutes(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    manifest["phases"]["recovery"]["ended_at"] = (
        datetime.fromisoformat(manifest["phases"]["recovery"]["started_at"])
        + timedelta(seconds=899)
    ).isoformat()
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "at least 900 seconds" in str(exc)
    else:
        raise AssertionError("short recovery phase was accepted")


def test_rejects_non_monotonic_sample_timestamps(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    samples = manifest["phases"]["pressure"]["metrics"][0]["samples"]
    samples[1]["timestamp"] = samples[0]["timestamp"]
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "strictly increasing" in str(exc)
    else:
        raise AssertionError("non-monotonic samples were accepted")


def test_rejects_sample_count_mismatch(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    manifest["phases"]["baseline"]["metrics"][0]["sample_count"] = 99
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "sample_count" in str(exc)
    else:
        raise AssertionError("incorrect sample count was accepted")


def test_rejects_path_traversal(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    outside = tmp_path / "outside.jsonl"
    outside.write_text("{}\\n", encoding="utf-8")
    manifest["phases"]["baseline"]["raw_artifacts"][0]["path"] = "../outside.jsonl"
    manifest["phases"]["baseline"]["raw_artifacts"][0]["size_bytes"] = outside.stat().st_size
    manifest["phases"]["baseline"]["raw_artifacts"][0]["sha256"] = hashlib.sha256(outside.read_bytes()).hexdigest()
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "escapes evidence root" in str(exc)
    else:
        raise AssertionError("path traversal was accepted")


def test_rejects_missing_or_changed_approved_policy(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    try:
        MODULE.validate_manifest(manifest, root)
    except ValueError as exc:
        assert "approved policy file is required" in str(exc)
    else:
        raise AssertionError("unverified policy digest was accepted")
    policy.write_text('{"policy_version":"changed"}', encoding="utf-8")
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "does not match manifest" in str(exc)
    else:
        raise AssertionError("changed approved policy was accepted")


def test_rejects_samples_that_do_not_cover_phase_window(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    samples = manifest["phases"]["baseline"]["metrics"][0]["samples"]
    start = datetime.fromisoformat(manifest["phases"]["baseline"]["started_at"])
    samples[:] = [
        {"timestamp": (start + timedelta(seconds=offset)).isoformat(), "value": index}
        for index, offset in enumerate(range(300, 841, 60))
    ]
    manifest["phases"]["baseline"]["metrics"][0]["sample_count"] = len(samples)
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "do not cover the full phase window" in str(exc)
    else:
        raise AssertionError("partial-window samples were accepted")


def test_rejects_non_finite_sampling_interval(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    manifest["phases"]["baseline"]["metrics"][0]["sampling_interval_seconds"] = float("nan")
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "positive number" in str(exc)
    else:
        raise AssertionError("non-finite sampling interval was accepted")



def test_rejects_non_finite_or_non_numeric_metric_sample_values(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    samples = manifest["phases"]["baseline"]["metrics"][0]["samples"]
    for invalid in (True, float("nan"), float("inf"), "not-a-number"):
        samples[0]["value"] = invalid
        try:
            MODULE.validate_manifest(manifest, root, policy)
        except ValueError as exc:
            assert "value must be a finite number" in str(exc)
        else:
            raise AssertionError(f"invalid metric sample value {invalid!r} was accepted")


def test_rejects_different_metric_coverage_between_phases(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    manifest["phases"]["recovery"]["metrics"][0]["name"] = "feed.normalized_records_delivered"
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "metric set differs from baseline" in str(exc)
        assert "feed.ticks_received" in str(exc)
        assert "feed.normalized_records_delivered" in str(exc)
    else:
        raise AssertionError("different phase metric coverage was accepted")


def test_rejects_same_raw_artifact_reused_across_phases(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    manifest["phases"]["pressure"]["raw_artifacts"] = [
        dict(manifest["phases"]["baseline"]["raw_artifacts"][0])
    ]
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "reuses a raw artifact" in str(exc)
    else:
        raise AssertionError("reused phase artifact was accepted")


def test_rejects_absolute_and_empty_raw_artifacts(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    artifact = manifest["phases"]["baseline"]["raw_artifacts"][0]
    path = root / artifact["path"]
    artifact["path"] = str(path)
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "relative path" in str(exc)
    else:
        raise AssertionError("absolute path was accepted")
    artifact["path"] = path.name
    path.write_bytes(b"")
    artifact["size_bytes"] = 0
    artifact["sha256"] = hashlib.sha256(b"").hexdigest()
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "non-empty raw artifact" in str(exc)
    else:
        raise AssertionError("empty raw capture was accepted")


def test_rejects_single_sample_or_changed_sampling_interval(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    metric = manifest["phases"]["baseline"]["metrics"][0]
    samples = metric["samples"]
    metric["sampling_interval_seconds"] = 900
    metric["samples"] = samples[:1]
    metric["sample_count"] = 1
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "at least two observations" in str(exc)
    else:
        raise AssertionError("one sample was accepted as fifteen-minute coverage")
    metric["sampling_interval_seconds"] = 60
    metric["samples"] = samples
    metric["sample_count"] = len(samples)
    manifest["phases"]["recovery"]["metrics"][0]["sampling_interval_seconds"] = 120
    try:
        MODULE.validate_manifest(manifest, root, policy)
    except ValueError as exc:
        assert "sampling interval differs" in str(exc)
    else:
        raise AssertionError("changed sampling interval was accepted")


def test_integrity_report_does_not_claim_policy_approval_or_raw_metric_recomputation(tmp_path):
    root, manifest, policy = _fixture(tmp_path)
    report = MODULE.validate_manifest(manifest, root, policy)
    assert report["approved_policy_bytes_verified"] is True
    assert report["owner_approval_authenticity_verified"] is False
    assert report["metric_sample_values_recomputed_from_raw"] is False
    assert report["production_latency_certified"] is False
