from __future__ import annotations

import csv
import hashlib
import importlib.util
import json
from pathlib import Path
import sys

HELPERS = Path(__file__).with_name("test_batch8_historical_corpus_validator.py")
HELPER_SPEC = importlib.util.spec_from_file_location("batch8_corpus_test_helpers", HELPERS)
HELPERS_MODULE = importlib.util.module_from_spec(HELPER_SPEC)
assert HELPER_SPEC.loader is not None
sys.modules[HELPER_SPEC.name] = HELPERS_MODULE
HELPER_SPEC.loader.exec_module(HELPERS_MODULE)
MARKET_FIELDS = HELPERS_MODULE.MARKET_FIELDS
digest = HELPERS_MODULE.digest
make_manifest = HELPERS_MODULE.make_manifest
write_csv = HELPERS_MODULE.write_csv

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "validate_batch8_research_acceptance.py"
SPEC = importlib.util.spec_from_file_location("batch8_research_acceptance", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def _strict_manifest(tmp_path: Path) -> Path:
    manifest_path = make_manifest(tmp_path)
    manifest = json.loads(manifest_path.read_text())
    # Replace the two intake-only CE rows with a complete CE/PE pair per underlying.
    for index, item in enumerate(manifest["datasets"]):
        path = tmp_path / item["path"]
        rows = list(csv.DictReader(path.open()))
        rows[0]["source_event_id"] += "-CE"
        pe = dict(rows[0], option_type="PE", instrument_id=rows[0]["instrument_id"].replace("CE", "PE"),
                  source_event_id=rows[0]["source_event_id"].replace("-CE", "-PE"))
        write_csv(path, MARKET_FIELDS, [rows[0], pe])
        item["row_count"] = 2
        item["sha256"] = digest(path)
    labels = tmp_path / "labels.csv"
    write_csv(labels, ["event_id", "label", "label_timestamp", "label_source"], [
        {"event_id": "NIFTY-event-001-CE", "label": "UP", "label_timestamp": "2026-11-30T09:30:00+05:30", "label_source": "independent"},
        {"event_id": "BANKNIFTY-event-001-CE", "label": "DOWN", "label_timestamp": "2026-11-30T09:30:00+05:30", "label_source": "independent"},
    ])
    manifest["labels"]["row_count"] = 2
    manifest["labels"]["sha256"] = digest(labels)
    manifest["research_policy"] = {
        "policy_version": "v1", "approved_by": "research-owner",
        "approved_at": "2026-12-01T11:00:00+05:30",
        "min_sessions_per_underlying_expiry": 1,
        "min_source_rows_per_underlying_expiry": 2,
        "min_distinct_contracts_per_underlying_expiry": 2,
        "min_matched_labels": 2, "min_matched_label_ratio": 1.0,
        "max_missing_invalid_quote_fraction": 0.0,
        "required_label_classes": ["UP", "DOWN"], "min_label_class_count": 1,
        "label_horizon_seconds": 3600, "fit_or_select_parameters": False,
    }
    manifest_path.write_text(json.dumps(manifest))
    return manifest_path


def test_strict_acceptance_passes_only_against_declared_policy(tmp_path):
    report = MODULE.validate_research_acceptance(_strict_manifest(tmp_path))
    assert report["decision"] == "RESEARCH_ACCEPTANCE_PASSED"
    assert len(report["policy_sha256"]) == 64
    assert report["matched_independent_labels"] == 2



def test_strict_rejects_policy_approved_after_corpus_acquisition(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    manifest["research_policy"]["approved_at"] = "2026-12-01T12:01:00+05:30"
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "strictly earlier than provenance.acquired_at" in str(exc)
    else:
        raise AssertionError("post-acquisition policy approval must not count as preregistration")


def test_strict_rejects_policy_approved_at_acquisition_boundary(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    manifest["research_policy"]["approved_at"] = manifest["provenance"]["acquired_at"]
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "strictly earlier than provenance.acquired_at" in str(exc)
    else:
        raise AssertionError("policy approval at acquisition time is not strictly preregistered")


def test_strict_rejects_missing_ce_pe_pair(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    market = tmp_path / manifest["datasets"][0]["path"]
    rows = list(csv.DictReader(market.open()))
    write_csv(market, MARKET_FIELDS, rows[:1])
    manifest["datasets"][0]["row_count"] = 1
    manifest["datasets"][0]["sha256"] = digest(market)
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "CE/PE pair coverage missing" in str(exc)
    else:
        raise AssertionError("incomplete CE/PE pair must be rejected")


def test_strict_rejects_insufficient_sessions(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    manifest["research_policy"]["min_sessions_per_underlying_expiry"] = 2
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "insufficient sessions" in str(exc)
    else:
        raise AssertionError("policy session minimum must be enforced")


def test_strict_rejects_label_outside_horizon_and_low_ratio(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    labels = tmp_path / manifest["labels"]["path"]
    rows = list(csv.DictReader(labels.open()))
    rows[0]["label_timestamp"] = "2026-12-01T12:00:00+05:30"
    write_csv(labels, ["event_id", "label", "label_timestamp", "label_source"], rows)
    manifest["labels"]["sha256"] = digest(labels)
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "matched independent labels below policy" in str(exc) or "matched-label ratio" in str(exc)
    else:
        raise AssertionError("out-of-horizon labels must not count")


def test_strict_rejects_invalid_policy(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    manifest["research_policy"]["min_matched_label_ratio"] = 1.5
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "min_matched_label_ratio" in str(exc)
    else:
        raise AssertionError("invalid owner policy must fail closed")


def test_strict_rejects_non_finite_policy_fraction(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    manifest["research_policy"]["min_matched_label_ratio"] = float("nan")
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "min_matched_label_ratio" in str(exc)
    else:
        raise AssertionError("NaN policy fraction must be rejected")


def test_strict_counts_non_finite_quotes_as_invalid(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    market = tmp_path / manifest["datasets"][0]["path"]
    rows = list(csv.DictReader(market.open()))
    rows[0]["bid"] = "nan"
    write_csv(market, MARKET_FIELDS, rows)
    manifest["datasets"][0]["sha256"] = digest(market)
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "missing/invalid quote fraction" in str(exc)
    else:
        raise AssertionError("non-finite quote must count as invalid")


def test_strict_requires_each_matched_label_in_exactly_one_split(tmp_path):
    path = _strict_manifest(tmp_path)
    manifest = json.loads(path.read_text())
    policy = manifest["research_policy"]
    policy["fit_or_select_parameters"] = True
    policy["chronological_splits"] = {
        "train": {"start": "2026-11-30T09:00:00+05:30", "end": "2026-11-30T09:20:00+05:30"},
        "validation": {"start": "2026-11-30T09:31:00+05:30", "end": "2026-11-30T09:40:00+05:30"},
        "test": {"start": "2026-11-30T10:00:00+05:30", "end": "2026-11-30T10:30:00+05:30"},
    }
    policy["embargo_seconds"] = 0
    path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_research_acceptance(path)
    except MODULE.CorpusError as exc:
        assert "exactly one chronological split" in str(exc)
    else:
        raise AssertionError("matched label outside all splits must be rejected")
