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


def test_matching_watch_rows_and_claimed_labels_cannot_pass_full_coverage(tmp_path):
    manifest_path, manifest, event_path, _ = _fixture(tmp_path)
    event_rows = [json.loads(line) for line in event_path.read_text().splitlines()]
    event_rows[0]["event_class"] = "volume_counter_reset_epoch"
    event_rows[1]["event_class"] = "stale_spot_while_pre_move_held"
    manifest["source_events"]["sha256"] = _write(event_path, event_rows)
    manifest_path.write_text(json.dumps(manifest))
    report = MODULE.execute_replay(manifest_path, expected_commit="a" * 40)
    assert report["decision"] == "BATCH6_DETECTOR_REPLAY_MATCHED"
    assert report["observed_event_class_witnesses"] == {}
    assert set(report["missing_required_event_classes"]) == MODULE.REQUIRED_EVENT_CLASSES
    assert report["scoped_full_coverage_match"] is False
    assert report["historical_detector_replay_accepted"] is False


def _full_edge_matrix(tmp_path):
    # Synthetic regression only: this exercises strict mechanics, not
    # historical/provider authenticity. Expected states are written directly,
    # without calling or generating an oracle from the detector under test.
    from datetime import datetime, timezone

    manifest_path, manifest, event_path, oracle_path = _fixture(tmp_path)
    start = int(datetime(2026, 11, 30, 4, 0, tzinfo=timezone.utc).timestamp()) * 10**9
    tokens = ["NIFTY-25000-CE", "NIFTY-25100-CE"]
    events, oracle = [], []

    def frame(stamp, now, volume, *, mark=100, iv=0.22, spot_stamp=None):
        sequence = len(events) + 1
        return {
            "source_event_id": f"nse-session-a-{sequence:03d}",
            "source_sequence": sequence,
            "delivery_id": f"delivery-{sequence:03d}",
            "delivery_sequence": sequence,
            "event_class": "untrusted_label",
            "source_timestamp_ns": stamp,
            "now_ns": now,
            "spot_price": 25000.0,
            "spot_timestamp_ns": stamp if spot_stamp is None else spot_stamp,
            "quotes": [{
                "token": token, "timestamp_ns": stamp, "volume": volume,
                "option_type": "CE", "bid": mark - 0.5, "ask": mark + 0.5,
            } for token in tokens],
            "metrics": [{
                "token": token, "source_timestamp_ns": stamp, "spot_timestamp_ns": stamp,
                "iv_input": "BID_ASK_MIDPOINT", "iv": iv,
            } for token in tokens],
        }

    waiting = dict.fromkeys(MODULE.ACCEPTANCE_STATE_FIELDS)
    waiting.update(state="WATCH", signals_allowed=False, score=0, contracts_confirming=0,
                   baseline_status="WARMING", reason="waiting for new volume, premium and IV ticks")

    def add(event, state):
        events.append(event)
        oracle.append({"delivery_id": event["delivery_id"], "expected_state": state})

    for i in range(12):
        stamp = start + i * 10**10
        expect = {**waiting, "reason": "collecting spot history"} if i == 0 else waiting
        add(frame(stamp, stamp, 100 + 10 * i), expect)
    trigger = start + 12 * 10**10
    pre = {
        "state": "PRE_MOVE", "direction": "BULLISH", "signals_allowed": True, "score": 3,
        "contracts_confirming": 2, "qualifying_tokens": tokens,
        "source_timestamp_ns": trigger, "spot_timestamp_ns": trigger,
        "spot_change_pct": 0.0, "spot_change_60s_pct": 0.0,
        "volume_ratio": 10.91, "premium_change_pct": 1.0, "iv_change_points": 0.2,
        "evidence_at_ns": trigger, "baseline_status": "READY",
        "reason": "early-entry candidate: multi-contract volume, premium and IV pressure before a material spot move",
    }
    alert_event = frame(trigger, trigger, 310, mark=101, iv=0.42)
    add(alert_event, pre)
    held = {**pre, "reason": "holding last valid alert state; waiting for a newer broker observation"}
    duplicate = {
        **alert_event, "delivery_id": "delivery-duplicate", "delivery_sequence": 14,
        "now_ns": trigger + 10**9, "event_class": "duplicate_source_identity",
    }
    add(duplicate, held)
    delayed = frame(trigger - 5 * 10**9, trigger + 2 * 10**9, 99000, mark=88, iv=0.11)
    add(delayed, held)
    conflicting = frame(trigger + 3 * 10**9, trigger + 3 * 10**9, 400)
    conflicting["metrics"] += [{**metric, "iv": 0.99} for metric in conflicting["metrics"]]
    add(conflicting, held)
    reset = frame(trigger + 4 * 10**9, trigger + 4 * 10**9, 5)
    reset["quotes"][1]["timestamp_ns"] = []
    add(reset, waiting)

    manifest["source_events"]["sha256"] = _write(event_path, events)
    manifest["independent_oracle"]["sha256"] = _write(oracle_path, oracle)
    manifest_path.write_text(json.dumps(manifest))
    return manifest_path, manifest, event_path, oracle_path


def test_strict_replay_executes_all_seven_observable_edge_classes(tmp_path):
    path, _, _, _ = _full_edge_matrix(tmp_path)
    report = MODULE.execute_replay(path, expected_commit="a" * 40)
    assert report["mismatched_events"] == 0, [r for r in report["comparisons"] if not r["match"]]
    assert set(report["observed_event_class_witnesses"]) == MODULE.REQUIRED_EVENT_CLASSES
    assert report["all_oracle_rows_cover_full_state"] is True
    assert report["all_evaluations_in_declared_session"] is True
    assert report["scoped_full_coverage_match"] is True
    assert report["historical_detector_replay_accepted"] is False
    assert report["provider_authenticity_verified"] is False
    assert report["independent_oracle_authenticity_verified"] is False
    assert MODULE.execute_replay(path)["scoped_full_coverage_match"] is False


def test_strict_replay_catches_extended_state_oracle_error(tmp_path):
    path, manifest, _, oracle_path = _full_edge_matrix(tmp_path)
    rows = [json.loads(line) for line in oracle_path.read_text().splitlines()]
    rows[12]["expected_state"]["volume_ratio"] += 1
    manifest["independent_oracle"]["sha256"] = _write(oracle_path, rows)
    path.write_text(json.dumps(manifest))
    report = MODULE.execute_replay(path, expected_commit="a" * 40)
    assert report["mismatched_events"] == 1
    assert report["scoped_full_coverage_match"] is False


def test_replay_rejects_wrong_commit_or_shared_oracle_artifact(tmp_path):
    path, manifest, _, _ = _fixture(tmp_path)
    try:
        MODULE.execute_replay(path, expected_commit="b" * 40)
    except MODULE.ReplayError as exc:
        assert "expected replay commit" in str(exc)
    else:
        raise AssertionError("wrong commit must be rejected")
    manifest["independent_oracle"] = dict(manifest["source_events"])
    path.write_text(json.dumps(manifest))
    try:
        MODULE.execute_replay(path)
    except MODULE.ReplayError as exc:
        assert "distinct artifacts" in str(exc)
    else:
        raise AssertionError("source and oracle paths must not coincide")


def test_replay_checks_exact_read_hash_and_rejects_excessive_lines(tmp_path):
    path, _, event_path, _ = _fixture(tmp_path)
    event_path.write_text(event_path.read_text() + "\n")
    try:
        MODULE.execute_replay(path)
    except MODULE.ReplayError as exc:
        assert "SHA-256 mismatch" in str(exc)
    else:
        raise AssertionError("modified source must not pass")
    original = MODULE.MAX_JSONL_ROWS
    try:
        MODULE.MAX_JSONL_ROWS = 1
        try:
            MODULE.execute_replay(path)
        except MODULE.ReplayError as exc:
            assert "line limit" in str(exc)
        else:
            raise AssertionError("over-limit evidence must not pass")
    finally:
        MODULE.MAX_JSONL_ROWS = original


def test_replay_does_not_treat_numeric_boolean_as_oracle_match(tmp_path):
    path, manifest, _, oracle_path = _fixture(tmp_path)
    rows = [json.loads(line) for line in oracle_path.read_text().splitlines()]
    rows[0]["expected_state"]["signals_allowed"] = 0
    manifest["independent_oracle"]["sha256"] = _write(oracle_path, rows)
    path.write_text(json.dumps(manifest))
    report = MODULE.execute_replay(path)
    assert report["mismatched_events"] == 1


def test_acceptance_cli_exit_code_distinguishes_match_from_coverage(tmp_path):
    import os
    import subprocess
    import sys

    env = {**os.environ, "PYTHONPATH": os.pathsep.join(
        value for value in (str(SCRIPT.parents[1]), os.environ.get("PYTHONPATH")) if value
    )}
    incomplete = tmp_path / "incomplete"
    incomplete.mkdir()
    path, _, _, _ = _fixture(incomplete)
    args = [sys.executable, str(SCRIPT), "--manifest", str(path), "--expected-commit", "a" * 40]
    assert subprocess.run(args, capture_output=True, env=env).returncode == 0
    result = subprocess.run(args + ["--require-acceptance-coverage"], capture_output=True, env=env)
    assert result.returncode == 1
    assert json.loads(result.stdout)["scoped_full_coverage_match"] is False

    complete = tmp_path / "complete"
    complete.mkdir()
    path, _, _, _ = _full_edge_matrix(complete)
    args[3] = str(path)
    result = subprocess.run(args + ["--require-acceptance-coverage"], capture_output=True, env=env)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["scoped_full_coverage_match"] is True
