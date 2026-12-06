from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "replay_batch6_early_move_detector.py"
SPEC = importlib.util.spec_from_file_location("batch6_detector_replay", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def _write(path: Path, rows):
    path.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in rows), encoding="utf-8")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _fixture(tmp_path):
    events = [
        {
            "source_event_id": "nse-session-a-001",
            "delivery_id": "delivery-001",
            "delivery_sequence": 1,
            "event_class": "baseline_spot",
            "source_timestamp_ns": 100_000_000_000,
            "source_sequence": 1,
            "now_ns": 100_000_000_000,
            "spot_price": 25000.0,
            "spot_timestamp_ns": 100_000_000_000,
            "quotes": [],
            "metrics": [],
        },
        {
            "source_event_id": "nse-session-a-002",
            "delivery_id": "delivery-002",
            "delivery_sequence": 2,
            "event_class": "spot_history",
            "source_timestamp_ns": 110_000_000_000,
            "source_sequence": 2,
            "now_ns": 110_000_000_000,
            "spot_price": 25010.0,
            "spot_timestamp_ns": 110_000_000_000,
            "quotes": [],
            "metrics": [],
        },
    ]
    fields = {
        "state": "WATCH", "direction": None, "signals_allowed": False,
        "score": 0, "contracts_confirming": 0, "qualifying_tokens": None,
        "source_timestamp_ns": None, "spot_timestamp_ns": None,
        "spot_change_pct": None, "spot_change_60s_pct": None,
        "reason": "collecting spot history",
    }
    second = {
        **fields,
        "reason": "waiting for new volume, premium and IV ticks",
    }
    event_path, oracle_path = tmp_path / "events.jsonl", tmp_path / "oracle.jsonl"
    event_hash = _write(event_path, events)
    oracle_hash = _write(oracle_path, [
        {"delivery_id": events[0]["delivery_id"], "expected_state": fields},
        {"delivery_id": events[1]["delivery_id"], "expected_state": second},
    ])
    manifest = {
        "schema_version": 1, "evidence_kind": "captured_historical",
        "repository_commit": "a" * 40, "harness_version": "1",
        "source_provider": "licensed-feed", "source_event_id_namespace": "nse-session-a-",
        "underlying": "NIFTY", "expiry_class": "WEEKLY", "session_date": "2026-11-30",
        "source_events": {"path": event_path.name, "sha256": event_hash},
        "independent_oracle": {"path": oracle_path.name, "sha256": oracle_hash},
        "oracle_metadata": {
            "author": "independent-reviewer", "methodology": "manual adjudication",
            "reference": "review-123", "independent_of_detector_output": True,
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return manifest_path, manifest, event_path, oracle_path


def test_executes_real_detector_and_matches_independent_oracle(tmp_path):
    manifest_path, _, _, _ = _fixture(tmp_path)
    report = MODULE.execute_replay(manifest_path)
    assert report["detector_executed"] is True
    assert report["detector"].endswith("IVEarlyMoveDetector")
    assert report["decision"] == "BATCH6_DETECTOR_REPLAY_MATCHED"
    assert report["matched_events"] == 2
    assert report["mismatched_events"] == 0
    assert report["strategy_performance_evaluated"] is False


def test_rejects_oracle_mismatch_after_detector_execution(tmp_path):
    manifest_path, manifest, _, oracle_path = _fixture(tmp_path)
    rows = [json.loads(line) for line in oracle_path.read_text().splitlines()]
    rows[0]["expected_state"]["reason"] = "wrong expected state"
    oracle_hash = _write(oracle_path, rows)
    manifest["independent_oracle"]["sha256"] = oracle_hash
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    report = MODULE.execute_replay(manifest_path)
    assert report["decision"] == "BATCH6_DETECTOR_REPLAY_MISMATCH"
    assert report["mismatched_events"] == 1


def test_rejects_synthetic_events(tmp_path):
    manifest_path, manifest, _, _ = _fixture(tmp_path)
    manifest["evidence_kind"] = "synthetic"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    try:
        MODULE.execute_replay(manifest_path)
    except MODULE.ReplayError as exc:
        assert "captured_historical" in str(exc)
    else:
        raise AssertionError("synthetic events must not pass historical replay")


def test_accepts_out_of_order_source_arrival_when_delivery_order_is_valid(tmp_path):
    manifest_path, manifest, event_path, _ = _fixture(tmp_path)
    rows = [json.loads(line) for line in event_path.read_text().splitlines()]
    rows = [rows[1], rows[0]]
    rows[0]["delivery_id"], rows[0]["delivery_sequence"] = "delivery-001", 1
    rows[1]["delivery_id"], rows[1]["delivery_sequence"] = "delivery-002", 2
    rows[1]["now_ns"] = 120_000_000_000
    event_hash = _write(event_path, rows)
    oracle_path = tmp_path / "oracle.jsonl"
    oracle_hash = _write(oracle_path, [
        {"delivery_id": "delivery-001", "expected_state": {
            "state": "WATCH", "direction": None, "signals_allowed": False,
            "score": 0, "contracts_confirming": 0, "qualifying_tokens": None,
            "source_timestamp_ns": None, "spot_timestamp_ns": None,
            "spot_change_pct": None, "spot_change_60s_pct": None,
            "reason": "collecting spot history",
        }},
        {"delivery_id": "delivery-002", "expected_state": {
            "state": "WATCH", "direction": None, "signals_allowed": False,
            "score": 0, "contracts_confirming": 0, "qualifying_tokens": None,
            "source_timestamp_ns": None, "spot_timestamp_ns": None,
            "spot_change_pct": None, "spot_change_60s_pct": None,
            "reason": "collecting spot history",
        }},
    ])
    manifest["source_events"]["sha256"] = event_hash
    manifest["independent_oracle"]["sha256"] = oracle_hash
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    report = MODULE.execute_replay(manifest_path)
    assert report["decision"] == "BATCH6_DETECTOR_REPLAY_MATCHED"
    assert report["unique_source_event_count"] == 2



def test_accepts_duplicate_delivery_with_same_source_payload(tmp_path):
    manifest_path, manifest, event_path, oracle_path = _fixture(tmp_path)
    rows = [json.loads(line) for line in event_path.read_text().splitlines()]
    duplicate = dict(rows[0])
    duplicate["delivery_id"] = "delivery-duplicate"
    duplicate["delivery_sequence"] = 2
    duplicate["now_ns"] = 105_000_000_000
    rows[0]["delivery_sequence"] = 1
    rows = [rows[0], duplicate]
    event_hash = _write(event_path, rows)
    oracle_hash = _write(oracle_path, [
        {"delivery_id": "delivery-001", "expected_state": {
            "state": "WATCH", "direction": None, "signals_allowed": False,
            "score": 0, "contracts_confirming": 0, "qualifying_tokens": None,
            "source_timestamp_ns": None, "spot_timestamp_ns": None,
            "spot_change_pct": None, "spot_change_60s_pct": None,
            "reason": "collecting spot history",
        }},
        {"delivery_id": "delivery-duplicate", "expected_state": {
            "state": "WATCH", "direction": None, "signals_allowed": False,
            "score": 0, "contracts_confirming": 0, "qualifying_tokens": None,
            "source_timestamp_ns": None, "spot_timestamp_ns": None,
            "spot_change_pct": None, "spot_change_60s_pct": None,
            "reason": "collecting spot history",
        }},
    ])
    manifest["source_events"]["sha256"] = event_hash
    manifest["independent_oracle"]["sha256"] = oracle_hash
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    report = MODULE.execute_replay(manifest_path)
    assert report["decision"] == "BATCH6_DETECTOR_REPLAY_MATCHED"
    assert report["event_count"] == 2
    assert report["unique_source_event_count"] == 1
    assert report["duplicate_source_deliveries"] == 1


def test_rejects_conflicting_duplicate_source_identity(tmp_path):
    manifest_path, manifest, event_path, _ = _fixture(tmp_path)
    rows = [json.loads(line) for line in event_path.read_text().splitlines()]
    duplicate = dict(rows[0])
    duplicate["delivery_id"] = "delivery-duplicate"
    duplicate["delivery_sequence"] = 2
    duplicate["now_ns"] = 105_000_000_000
    duplicate["spot_price"] = 25100.0
    rows[0]["delivery_sequence"] = 1
    event_hash = _write(event_path, [rows[0], duplicate])
    manifest["source_events"]["sha256"] = event_hash
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    try:
        MODULE.execute_replay(manifest_path)
    except MODULE.ReplayError as exc:
        assert "conflicting source payload" in str(exc)
    else:
        raise AssertionError("conflicting duplicate source identity must fail")


def test_rejects_non_finite_or_boolean_spot_price(tmp_path):
    import math
    for invalid in (True, float("nan"), float("inf"), 0.0):
        case_dir = tmp_path / str(invalid)
        case_dir.mkdir()
        manifest_path, manifest, event_path, _ = _fixture(case_dir)
        rows = [json.loads(line) for line in event_path.read_text().splitlines()]
        rows[0]["spot_price"] = invalid
        event_hash = _write(event_path, rows)
        manifest["source_events"]["sha256"] = event_hash
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        try:
            MODULE.execute_replay(manifest_path)
        except MODULE.ReplayError as exc:
            assert "finite and positive" in str(exc)
        else:
            raise AssertionError(f"invalid spot price {invalid!r} was accepted")


def test_rejects_malformed_repository_commit_sha(tmp_path):
    manifest_path, manifest, _, _ = _fixture(tmp_path)
    manifest["repository_commit"] = "not-a-commit"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    try:
        MODULE.execute_replay(manifest_path)
    except MODULE.ReplayError as exc:
        assert "full lowercase Git commit SHA" in str(exc)
    else:
        raise AssertionError("malformed repository commit was accepted")
