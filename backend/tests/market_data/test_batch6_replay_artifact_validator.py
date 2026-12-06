from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "validate_batch6_replay_artifact.py"
SPEC = importlib.util.spec_from_file_location("batch6_replay_artifact", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)

CLASSES = sorted(MODULE.REQUIRED_EVENT_CLASSES)
STATE = {
    "detector_state": "WATCH", "direction": None,
    "signals_allowed": False, "accepted_source_timestamp_ns": 1800000000000000000,
}


def _hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_artifact(tmp_path: Path) -> Path:
    source = tmp_path / "source-manifest.json"
    source.write_text('{"source":"licensed-captured-feed"}')
    events = []
    for index, event_class in enumerate(CLASSES):
        expected = dict(STATE)
        if event_class == "stale_spot_while_pre_move_held":
            expected.update(detector_state="PRE_MOVE", direction="BULLISH", signals_allowed=True)
        event = {
            "source_event_id": f"feed-session-001-{index}",
            "event_class": event_class,
            "source_timestamp": f"2026-11-30T09:{20+index:02d}:00+05:30",
            "expected_state": expected,
            "observed_state": dict(expected),
        }
        if event_class == "malformed_event_with_valid_sibling":
            event["valid_sibling_observations"] = 1
        events.append(event)
    artifact = {
        "schema_version": 1, "evidence_kind": "captured_historical",
        "repository_commit": "a" * 40, "replay_harness_version": "v1",
        "source_provider": "licensed-provider", "source_event_id_namespace": "feed-session-001-",
        "underlying": "NIFTY", "expiry_class": "WEEKLY", "session_date": "2026-11-30",
        "ordering_rule": "source_timestamp_then_source_sequence", "replay_speed": "1",
        "source_manifest": {"path": "source-manifest.json", "sha256": _hash(source)},
        "expected_state_oracle": {
            "version": "oracle-v1", "author": "independent-reviewer",
            "methodology": "manual expected-state adjudication",
            "source_reference": "review-ticket-1", "independent_of_detector_output": True,
        },
        "source_event_count": len(events), "events": events,
    }
    path = tmp_path / "replay.json"
    path.write_text(json.dumps(artifact))
    return path


def test_accepts_complete_captured_historical_replay_against_independent_oracle(tmp_path):
    report = MODULE.validate_replay_artifact(make_artifact(tmp_path))
    assert report["decision"] == "BATCH6_REPLAY_ARTIFACT_INTEGRITY_ACCEPTED"
    assert report["artifact_states_match_declared_oracle"] is True
    assert report["detector_executed_by_validator"] is False
    assert report["historical_detector_replay_accepted"] is False
    assert report["strategy_performance_evaluated"] is False


def test_rejects_synthetic_fixture_as_historical_acceptance(tmp_path):
    path = make_artifact(tmp_path)
    artifact = json.loads(path.read_text())
    artifact["evidence_kind"] = "synthetic"
    path.write_text(json.dumps(artifact))
    try:
        MODULE.validate_replay_artifact(path)
    except MODULE.CorpusError as exc:
        assert "synthetic" in str(exc)
    else:
        raise AssertionError("synthetic replay cannot establish historical acceptance")


def test_rejects_missing_required_event_class(tmp_path):
    path = make_artifact(tmp_path)
    artifact = json.loads(path.read_text())
    artifact["events"].pop()
    artifact["source_event_count"] -= 1
    path.write_text(json.dumps(artifact))
    try:
        MODULE.validate_replay_artifact(path)
    except MODULE.CorpusError as exc:
        assert "required event classes missing" in str(exc)
    else:
        raise AssertionError("all seven event classes are mandatory")


def test_rejects_observed_state_mismatch(tmp_path):
    path = make_artifact(tmp_path)
    artifact = json.loads(path.read_text())
    artifact["events"][0]["observed_state"]["signals_allowed"] = True
    path.write_text(json.dumps(artifact))
    try:
        MODULE.validate_replay_artifact(path)
    except MODULE.CorpusError as exc:
        assert "does not match independent oracle" in str(exc)
    else:
        raise AssertionError("oracle mismatch must fail")


def test_rejects_non_independent_oracle(tmp_path):
    path = make_artifact(tmp_path)
    artifact = json.loads(path.read_text())
    artifact["expected_state_oracle"]["independent_of_detector_output"] = False
    path.write_text(json.dumps(artifact))
    try:
        MODULE.validate_replay_artifact(path)
    except MODULE.CorpusError as exc:
        assert "independent of detector output" in str(exc)
    else:
        raise AssertionError("detector-derived oracle must fail")


def test_rejects_manifest_hash_mismatch_and_path_traversal(tmp_path):
    path = make_artifact(tmp_path)
    artifact = json.loads(path.read_text())
    artifact["source_manifest"]["sha256"] = "0" * 64
    path.write_text(json.dumps(artifact))
    try:
        MODULE.validate_replay_artifact(path)
    except MODULE.CorpusError as exc:
        assert "SHA-256 mismatch" in str(exc)
    else:
        raise AssertionError("modified source manifest must fail")
    artifact["source_manifest"] = {"path": "../outside.json", "sha256": "0" * 64}
    path.write_text(json.dumps(artifact))
    try:
        MODULE.validate_replay_artifact(path)
    except MODULE.CorpusError as exc:
        assert "escapes" in str(exc)
    else:
        raise AssertionError("path traversal must fail")


def test_rejects_malformed_event_without_valid_sibling_evidence(tmp_path):
    path = make_artifact(tmp_path)
    artifact = json.loads(path.read_text())
    for event in artifact["events"]:
        if event["event_class"] == "malformed_event_with_valid_sibling":
            event["valid_sibling_observations"] = 0
    path.write_text(json.dumps(artifact))
    try:
        MODULE.validate_replay_artifact(path)
    except MODULE.CorpusError as exc:
        assert "valid sibling" in str(exc)
    else:
        raise AssertionError("malformed event scenario needs valid sibling evidence")
