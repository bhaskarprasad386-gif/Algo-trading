from __future__ import annotations

import csv
import hashlib
import importlib.util
import json
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "validate_batch8_historical_corpus.py"
SPEC = importlib.util.spec_from_file_location("batch8_corpus_validator", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(MODULE)

MARKET_FIELDS = [
    "timestamp", "underlying", "expiry", "expiry_class", "option_type", "strike",
    "spot", "bid", "ask", "ltp", "volume", "open_interest", "instrument_id",
    "source_event_id",
]


def write_csv(path: Path, fields: list[str], rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_manifest(tmp_path: Path) -> Path:
    datasets = []
    event_ids = []
    for underlying, expiry_class in (("NIFTY", "WEEKLY"), ("BANKNIFTY", "MONTHLY")):
        filename = f"{underlying.lower()}.csv"
        path = tmp_path / filename
        event_id = f"{underlying}-event-001"
        event_ids.append(event_id)
        write_csv(path, MARKET_FIELDS, [{
            "timestamp": "2026-11-30T09:20:00+05:30", "underlying": underlying,
            "expiry": "2026-12-03" if underlying == "NIFTY" else "2026-12-31",
            "expiry_class": expiry_class, "option_type": "CE", "strike": "26000",
            "spot": "26010", "bid": "100", "ask": "101", "ltp": "100.5",
            "volume": "1000", "open_interest": "2000", "instrument_id": f"{underlying}-CE-26000",
            "source_event_id": event_id,
        }])
        datasets.append({
            "path": filename, "sha256": digest(path), "row_count": 1,
            "underlying": underlying, "expiry_class": expiry_class,
        })
    label_path = tmp_path / "labels.csv"
    write_csv(label_path, ["event_id", "label", "label_timestamp", "label_source"], [{
        "event_id": event_ids[0], "label": "UP_MOVE", "label_timestamp": "2026-11-30T10:20:00+05:30",
        "label_source": "independent-review-v1",
    }])
    manifest = {
        "schema_version": 1,
        "provenance": {
            "provider": "approved historical provider", "source_reference": "dataset-ticket-001",
            "acquired_at": "2026-12-01T12:00:00+05:30", "timezone": "Asia/Kolkata",
            "license_or_usage_basis": "approved research license",
        },
        "datasets": datasets,
        "labels": {
            "path": "labels.csv", "sha256": digest(label_path), "row_count": 1,
            "independent_of_strategy": True, "labeler": "independent-reviewer",
            "methodology": "fixed-horizon-underlying-return", "version": "v1",
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return manifest_path


def test_accepts_provenance_backed_nifty_weekly_and_banknifty_monthly_corpus(tmp_path):
    report = MODULE.validate_manifest(make_manifest(tmp_path))
    assert report["decision"] == "CORPUS_ACCEPTED_FOR_OFFLINE_RESEARCH"
    assert report["market_rows"] == 2
    assert report["matched_labeled_events"] == 1
    assert report["strategy_performance_claims"] is False


def test_rejects_strategy_derived_labels(tmp_path):
    manifest_path = make_manifest(tmp_path)
    manifest = json.loads(manifest_path.read_text())
    manifest["labels"]["independent_of_strategy"] = False
    manifest_path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_manifest(manifest_path)
    except MODULE.CorpusError as exc:
        assert "independently authored" in str(exc)
    else:
        raise AssertionError("strategy-derived labels must be rejected")


def test_rejects_missing_required_underlying_expiry_coverage(tmp_path):
    manifest_path = make_manifest(tmp_path)
    manifest = json.loads(manifest_path.read_text())
    manifest["datasets"].pop()
    manifest_path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_manifest(manifest_path)
    except MODULE.CorpusError as exc:
        assert "coverage missing" in str(exc)
    else:
        raise AssertionError("missing BANKNIFTY monthly coverage must be rejected")


def test_rejects_hash_mismatch_before_reading_market_rows(tmp_path):
    manifest_path = make_manifest(tmp_path)
    manifest = json.loads(manifest_path.read_text())
    manifest["datasets"][0]["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_manifest(manifest_path)
    except MODULE.CorpusError as exc:
        assert "SHA-256 mismatch" in str(exc)
    else:
        raise AssertionError("modified corpus must fail its hash check")


def test_rejects_naive_market_timestamp(tmp_path):
    manifest_path = make_manifest(tmp_path)
    market = tmp_path / "nifty.csv"
    rows = list(csv.DictReader(market.open()))
    rows[0]["timestamp"] = "2026-11-30T09:20:00"
    write_csv(market, MARKET_FIELDS, rows)
    manifest = json.loads(manifest_path.read_text())
    manifest["datasets"][0]["sha256"] = digest(market)
    manifest_path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_manifest(manifest_path)
    except MODULE.CorpusError as exc:
        assert "UTC offset" in str(exc)
    else:
        raise AssertionError("naive market timestamps must be rejected")


def test_rejects_crossed_bid_ask(tmp_path):
    manifest_path = make_manifest(tmp_path)
    market = tmp_path / "nifty.csv"
    rows = list(csv.DictReader(market.open()))
    rows[0]["bid"], rows[0]["ask"] = "105", "100"
    write_csv(market, MARKET_FIELDS, rows)
    manifest = json.loads(manifest_path.read_text())
    manifest["datasets"][0]["sha256"] = digest(market)
    manifest_path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_manifest(manifest_path)
    except MODULE.CorpusError as exc:
        assert "bid exceeds ask" in str(exc)
    else:
        raise AssertionError("crossed bid/ask must be rejected")


def test_rejects_unmatched_independent_labels(tmp_path):
    manifest_path = make_manifest(tmp_path)
    labels = tmp_path / "labels.csv"
    write_csv(labels, ["event_id", "label", "label_timestamp", "label_source"], [{
        "event_id": "unknown-event", "label": "UP_MOVE",
        "label_timestamp": "2026-11-30T10:20:00+05:30", "label_source": "review-v1",
    }])
    manifest = json.loads(manifest_path.read_text())
    manifest["labels"]["sha256"] = digest(labels)
    manifest_path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_manifest(manifest_path)
    except MODULE.CorpusError as exc:
        assert "do not reference any market source_event_id" in str(exc)
    else:
        raise AssertionError("unmatched labels must be rejected")


def test_rejects_manifest_path_traversal(tmp_path):
    manifest_path = make_manifest(tmp_path)
    outside = tmp_path.parent / "outside.csv"
    outside.write_text("not used")
    manifest = json.loads(manifest_path.read_text())
    manifest["datasets"][0]["path"] = "../outside.csv"
    manifest_path.write_text(json.dumps(manifest))
    try:
        MODULE.validate_manifest(manifest_path)
    except MODULE.CorpusError as exc:
        assert "escapes manifest directory" in str(exc)
    else:
        raise AssertionError("path traversal must be rejected")
