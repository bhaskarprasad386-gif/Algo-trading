#!/usr/bin/env python3
"""Offline validator for Batch 6 historical source-event replay artifacts."""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from validate_batch8_historical_corpus import CorpusError, _timestamp

REQUIRED_EVENT_CLASSES = {
    "duplicate_source_identity",
    "delayed_after_newer",
    "out_of_order_cumulative_volume",
    "volume_counter_reset_epoch",
    "stale_spot_while_pre_move_held",
    "conflicting_iv_metric_same_identity",
    "malformed_event_with_valid_sibling",
}
STATE_FIELDS = {"detector_state", "direction", "signals_allowed", "accepted_source_timestamp_ns"}


def _digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


def _relative_artifact(root: Path, item: Any, label: str) -> Path:
    if not isinstance(item, dict):
        raise CorpusError(f"{label} must be an object")
    relative, expected = item.get("path"), item.get("sha256")
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise CorpusError(f"{label}.path must be relative")
    path = (root / relative).resolve()
    if root.resolve() not in path.parents:
        raise CorpusError(f"{label}.path escapes replay artifact directory")
    if not path.is_file():
        raise CorpusError(f"{label} file does not exist")
    if not isinstance(expected, str) or len(expected) != 64 or _digest(path) != expected.lower():
        raise CorpusError(f"{label} SHA-256 mismatch")
    return path


def validate_replay_artifact(artifact_path: str | Path) -> dict[str, Any]:
    artifact_file = Path(artifact_path).resolve()
    try:
        artifact = json.loads(artifact_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CorpusError(f"cannot read replay artifact: {exc}") from exc
    if not isinstance(artifact, dict) or type(artifact.get("schema_version")) is not int or artifact["schema_version"] != 1:
        raise CorpusError("schema_version must be integer 1")
    if artifact.get("evidence_kind") != "captured_historical":
        raise CorpusError("synthetic or unspecified evidence cannot pass historical replay acceptance")
    for key in ("repository_commit", "replay_harness_version", "source_provider",
                "source_event_id_namespace", "underlying", "expiry_class",
                "session_date", "ordering_rule", "replay_speed"):
        if not isinstance(artifact.get(key), str) or not artifact[key].strip():
            raise CorpusError(f"{key} is required")
    if artifact["underlying"] not in {"NIFTY", "BANKNIFTY"}:
        raise CorpusError("underlying must be NIFTY or BANKNIFTY")
    expected_expiry = "WEEKLY" if artifact["underlying"] == "NIFTY" else "MONTHLY"
    if artifact["expiry_class"] != expected_expiry:
        raise CorpusError("underlying/expiry_class must match NIFTY WEEKLY or BANKNIFTY MONTHLY")
    _timestamp(artifact["session_date"] + "T00:00:00+00:00", "session_date")
    if artifact["ordering_rule"] != "source_timestamp_then_source_sequence":
        raise CorpusError("ordering_rule must be source_timestamp_then_source_sequence")
    try:
        speed = float(artifact["replay_speed"])
    except (TypeError, ValueError) as exc:
        raise CorpusError("replay_speed must be positive") from exc
    if isinstance(artifact["replay_speed"], bool) or speed <= 0:
        raise CorpusError("replay_speed must be positive")

    source_manifest = _relative_artifact(artifact_file.parent, artifact.get("source_manifest"), "source_manifest")
    oracle = artifact.get("expected_state_oracle")
    if not isinstance(oracle, dict):
        raise CorpusError("expected_state_oracle object is required")
    for key in ("version", "author", "methodology", "source_reference"):
        if not isinstance(oracle.get(key), str) or not oracle[key].strip():
            raise CorpusError(f"expected_state_oracle.{key} is required")
    if oracle.get("independent_of_detector_output") is not True:
        raise CorpusError("expected state oracle must be independent of detector output")

    events = artifact.get("events")
    if not isinstance(events, list) or not events:
        raise CorpusError("events must be a non-empty array")
    seen_ids: set[str] = set()
    seen_classes: set[str] = set()
    class_counts: dict[str, int] = {}
    for index, event in enumerate(events):
        label = f"events[{index}]"
        if not isinstance(event, dict):
            raise CorpusError(f"{label} must be an object")
        event_id = event.get("source_event_id")
        if not isinstance(event_id, str) or not event_id.strip() or event_id in seen_ids:
            raise CorpusError(f"{label}.source_event_id must be non-empty and unique")
        seen_ids.add(event_id)
        if not event_id.startswith(artifact["source_event_id_namespace"]):
            raise CorpusError(f"{label}.source_event_id is outside declared namespace")
        event_class = event.get("event_class")
        if event_class not in REQUIRED_EVENT_CLASSES:
            raise CorpusError(f"{label}.event_class is not a required Batch 6 event class")
        seen_classes.add(event_class)
        class_counts[event_class] = class_counts.get(event_class, 0) + 1
        _timestamp(event.get("source_timestamp"), f"{label}.source_timestamp")
        expected = event.get("expected_state")
        observed = event.get("observed_state")
        if not isinstance(expected, dict) or not isinstance(observed, dict):
            raise CorpusError(f"{label} expected_state and observed_state must be objects")
        if not STATE_FIELDS.issubset(expected) or not STATE_FIELDS.issubset(observed):
            raise CorpusError(f"{label} state objects missing deterministic fields")
        for state_name, state in (("expected_state", expected), ("observed_state", observed)):
            if not isinstance(state["detector_state"], str) or not isinstance(state["signals_allowed"], bool):
                raise CorpusError(f"{label}.{state_name} has invalid state types")
            accepted = state["accepted_source_timestamp_ns"]
            if accepted is not None and (isinstance(accepted, bool) or not isinstance(accepted, int) or accepted <= 0):
                raise CorpusError(f"{label}.{state_name}.accepted_source_timestamp_ns must be positive integer or null")
        if expected != observed:
            raise CorpusError(f"{label}: observed state does not match independent oracle")
        if event_class == "malformed_event_with_valid_sibling":
            siblings = event.get("valid_sibling_observations")
            if isinstance(siblings, bool) or not isinstance(siblings, int) or siblings < 1:
                raise CorpusError(f"{label} must prove at least one valid sibling observation")
        if event_class == "stale_spot_while_pre_move_held":
            if expected["detector_state"] != "PRE_MOVE" or expected["signals_allowed"] is not True:
                raise CorpusError(f"{label} must preserve held PRE_MOVE state for stale spot")

    missing = REQUIRED_EVENT_CLASSES - seen_classes
    if missing:
        raise CorpusError(f"required event classes missing: {', '.join(sorted(missing))}")
    declared_count = artifact.get("source_event_count")
    if isinstance(declared_count, bool) or not isinstance(declared_count, int) or declared_count != len(events):
        raise CorpusError("source_event_count must equal replay event count")
    return {
        "decision": "BATCH6_REPLAY_ARTIFACT_INTEGRITY_ACCEPTED",
        "repository_commit": artifact["repository_commit"],
        "source_manifest_sha256": _digest(source_manifest),
        "oracle_version": oracle["version"],
        "event_count": len(events),
        "event_class_counts": dict(sorted(class_counts.items())),
        "event_classes_covered": sorted(seen_classes),
        "artifact_states_match_declared_oracle": True,
        "detector_executed_by_validator": False,
        "historical_detector_replay_accepted": False,
        "strategy_performance_evaluated": False,
        "read_only": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact")
    args = parser.parse_args()
    try:
        report = validate_replay_artifact(args.artifact)
    except CorpusError as exc:
        parser.exit(2, f"BATCH 6 REPLAY REJECTED: {exc}\n")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
