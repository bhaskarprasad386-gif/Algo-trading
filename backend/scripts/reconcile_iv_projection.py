#!/usr/bin/env python3
"""Offline coverage check of one declared, stable IV owner-roster interval.

Only detached SQLite journal snapshots and an IV option-observation CSV are
read. Never imports application runtime, connects to brokers/production DB,
writes checkpoints or reconstructs native IV. A result is scoped to supplied
evidence, not a historical strategy or production certification.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import date
from pathlib import Path

COUNTS = {"NIFTY": 26, "BANKNIFTY": 22}
MAX_ROWS = 250_000
FIELDS = ("ltp", "bid", "ask", "volume")
COLUMNS = {
    "token", "underlying", "expiry", "strike", "option_type",
    "source_timestamp_ns", "sampled_at_ns", "spot_timestamp_ns",
    "iv", "iv_source", "iv_timestamp_ns", "oi", "oi_timestamp_ns", *FIELDS,
}


class EvidenceError(ValueError):
    pass


def _integer(value, field):
    if type(value) is not int or value <= 0:
        raise EvidenceError(f"{field} must be a positive integer")
    return value


def _sha(path):
    result = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def _artifact(root, spec):
    if not isinstance(spec, dict) or not isinstance(spec.get("path"), str):
        raise EvidenceError("artifact path and hash required")
    path = (root / spec["path"]).resolve()
    if not path.is_relative_to(root) or not path.is_file():
        raise EvidenceError("artifact must be a file inside the evidence directory")
    if _sha(path) != spec.get("sha256"):
        raise EvidenceError(f"SHA-256 mismatch: {path.name}")
    return path


def _valid_price(value):
    return (float(value) if type(value) in (int, float)
            and math.isfinite(value) and value > 0 else None)


def _valid_counter(value):
    return value if type(value) is int and value >= 0 else None


def _csv_number(value, *, integer=False):
    if value == "":
        return None
    try:
        parsed = int(value) if integer else float(value)
    except (ValueError, TypeError) as exc:
        raise EvidenceError("invalid observation numeric field") from exc
    if not math.isfinite(parsed) or parsed < 0:
        raise EvidenceError("negative or non-finite observation field")
    return parsed


def _roster(manifest):
    symbol = manifest.get("underlying")
    expiry = manifest.get("expiry")
    try:
        if date.fromisoformat(expiry).isoformat() != expiry:
            raise ValueError
    except (ValueError, TypeError) as exc:
        raise EvidenceError("canonical expiry required") from exc
    rows = manifest.get("contracts")
    if symbol not in COUNTS or not isinstance(rows, list) or len(rows) != COUNTS[symbol]:
        raise EvidenceError("exact owner roster (26 NIFTY or 22 BANKNIFTY contracts) required")
    contracts = {}
    pairs = set()
    for row in rows:
        if not isinstance(row, dict):
            raise EvidenceError("invalid contract")
        token, strike, side = row.get("token"), _valid_price(row.get("strike")), row.get("option_type")
        if (not isinstance(token, str) or not token or ":" in token or token != token.strip()
                or strike is None or side not in ("CE", "PE")
                or token in contracts or (strike, side) in pairs):
            raise EvidenceError("invalid or duplicate contract identity")
        contracts[token] = (strike, side)
        pairs.add((strike, side))
    if any((strike, "CE" if side == "PE" else "PE") not in pairs for strike, side in pairs):
        raise EvidenceError("owner roster must include complete CE/PE pairs")
    return symbol, expiry, contracts


def _identity(row, expiry, symbol, contracts, *, raw):
    token = row.get("token")
    strike = _valid_price(row.get("strike")) if raw else _csv_number(row.get("strike"))
    return (isinstance(token, str) and token in contracts and row.get("expiry") == expiry
            and row.get("underlying") == symbol
            and contracts[token] == (strike, row.get("option_type")))


def reconcile(manifest_path: Path) -> dict:
    """Bound work by explicit time scope, roster and max rows; fail closed."""
    path = manifest_path.resolve()
    manifest_digest = _sha(path)
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or type(manifest.get("schema_version")) is not int or manifest["schema_version"] != 1:
        raise EvidenceError("unsupported manifest schema")
    symbol, expiry, contracts = _roster(manifest)
    start = _integer(manifest.get("start_ns"), "start_ns")
    end = _integer(manifest.get("end_ns"), "end_ns")
    floor = _integer(manifest.get("projection_retained_from_ns"), "projection_retained_from_ns")
    capture = _integer(manifest.get("captured_at_ns"), "captured_at_ns")
    checkpoint = _integer(manifest.get("checkpoint_sequence"), "checkpoint_sequence")
    maximum = _integer(manifest.get("max_rows", MAX_ROWS), "max_rows")
    if not floor <= start < end <= capture or maximum > MAX_ROWS:
        raise EvidenceError("scope must lie within declared retained evidence and row cap")
    if manifest.get("stable_roster_and_settled_capture") is not True:
        raise EvidenceError("explicit stable-roster and settled-capture attestation required")
    specs = manifest.get("journal_shards")
    if not isinstance(specs, list) or not 1 <= len(specs) <= 32:
        raise EvidenceError("1–32 detached journal shards required")
    shard_paths = [_artifact(path.parent, spec) for spec in specs]
    projection_spec = manifest.get("projection_csv")
    projection = _artifact(path.parent, projection_spec)
    if len(set(shard_paths + [projection])) != len(shard_paths) + 1:
        raise EvidenceError("duplicate evidence files")
    counter = Counter()
    findings = []
    def flag(kind, key):
        counter[kind] += 1
        if len(findings) < 100:
            findings.append({"kind": kind, "token": key[0], "source_timestamp_ns": key[1]})

    raw_rows = {}
    ahead = set()
    seen_sequences = set()
    quarantined = set()
    observed_tokens = set()
    instruments = ["NFO:NFO:" + token for token in contracts]
    placeholders = ",".join("?" for _ in instruments)
    sql = (
        "SELECT instrument,timestamp_ns,sequence,payload_json,payload_hash FROM data_catalog "
        "WHERE source=? AND timeframe=? AND timestamp_ns>=? AND timestamp_ns<? "
        f"AND instrument IN ({placeholders}) ORDER BY timestamp_ns,sequence"
    )
    for shard in shard_paths:
        if any(Path(str(shard) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
            raise EvidenceError("journal evidence must be a detached SQLite backup without sidecars")
        with closing(sqlite3.connect(shard.as_uri() + "?mode=ro&immutable=1", uri=True)) as con:
            con.execute("PRAGMA query_only=ON")
            for instrument, timestamp, sequence, payload, digest in con.execute(
                sql, ("shared-index-runner", "tick", start, end, *instruments)
            ):
                counter["raw_rows"] += 1
                if counter["raw_rows"] > maximum:
                    raise EvidenceError("raw row cap exceeded; split the evidence interval")
                key = (instrument.rsplit(":", 1)[-1], timestamp)
                if not isinstance(payload, str) or hashlib.sha256(payload.encode()).hexdigest() != digest:
                    flag("raw_hash_error", key)
                    quarantined.add(key)
                    continue
                row = json.loads(payload)
                if (not isinstance(row, dict) or not _identity(row, expiry, symbol, contracts, raw=True)
                        or row.get("token") != key[0] or row.get("exchange") != "NFO"
                        or row.get("segment") != "NFO" or row.get("instrument_type") != "option"
                        or type(timestamp) is not int or type(row.get("timestamp_ns")) is not int or row["timestamp_ns"] != timestamp
                        or type(row.get("exchange_timestamp_ns")) is not int
                        or row["exchange_timestamp_ns"] != timestamp
                        or type(sequence) is not int or sequence <= 0 or sequence in seen_sequences):
                    flag("raw_identity_or_provenance_error", key)
                    quarantined.add(key)
                    continue
                seen_sequences.add(sequence)
                if sequence > checkpoint:
                    ahead.add(key)
                    counter["raw_ahead_of_checkpoint"] += 1
                    continue
                observed_tokens.add(key[0])
                normalized = tuple(_valid_price(row.get(f)) for f in FIELDS[:3]) + (
                    _valid_counter(row.get("volume")), _valid_counter(row.get("oi")),
                )
                if key in raw_rows:
                    counter["repeated_source_identity"] += 1
                    if raw_rows[key] != normalized and key not in quarantined:
                        flag("conflicting_raw_identity", key)
                        quarantined.add(key)
                else:
                    raw_rows[key] = normalized

    matched = set()
    projected_keys = set()
    with projection.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or not COLUMNS <= set(reader.fieldnames) or len(reader.fieldnames) != len(set(reader.fieldnames)):
            raise EvidenceError("projection CSV missing required or has duplicate columns")
        for row in reader:
            counter["projection_rows"] += 1
            if counter["projection_rows"] > maximum:
                raise EvidenceError("projection row cap exceeded; split the evidence interval")
            if None in row or any(row.get(f) is None for f in COLUMNS):
                raise EvidenceError("malformed projection CSV row")
            timestamp = _csv_number(row["source_timestamp_ns"], integer=True)
            key = (row["token"], timestamp)
            if timestamp is None or not start <= timestamp < end or not _identity(row, expiry, symbol, contracts, raw=False):
                flag("projection_identity_or_scope_error", key)
                continue
            if key in projected_keys:
                flag("duplicate_projection_identity", key)
                continue
            projected_keys.add(key)
            sampled = _csv_number(row["sampled_at_ns"], integer=True)
            spot = _csv_number(row["spot_timestamp_ns"], integer=True)
            iv = _csv_number(row["iv"])
            iv_time = _csv_number(row["iv_timestamp_ns"], integer=True)
            oi = _csv_number(row["oi"], integer=True)
            oi_time = _csv_number(row["oi_timestamp_ns"], integer=True)
            field_values = tuple(_csv_number(row[f], integer=(f == "volume")) for f in FIELDS)
            if (sampled is None or not timestamp <= sampled <= capture
                    or spot is None or not 0 < spot <= sampled
                    or (iv is not None and (not 0 < iv <= 500 or row["iv_source"] != "ANGEL_ONE"
                                             or iv_time is None or not 0 < iv_time <= sampled))
                    or (iv is None and iv_time is not None)
                    or (oi is not None and (oi_time is None or not 0 < oi_time <= timestamp))
                    or (oi is None and oi_time is not None)):
                flag("projection_provenance_error", key)
                continue
            if key in quarantined:
                flag("projection_ambiguous_raw", key)
            elif key in raw_rows:
                raw = raw_rows[key]
                # Last-known OI can legitimately be carried from an earlier tick.
                # Only compare current source OI when raw contained it; never
                # infer native IV from a price tick.
                if raw[4] is None and oi is not None:
                    counter["carried_oi_not_reconciled"] += 1
                if field_values != raw[:4] or (raw[4] is not None and (oi != raw[4] or oi_time != timestamp)):
                    flag("projection_value_mismatch", key)
                else:
                    matched.add(key)
            elif key in ahead:
                flag("projection_ahead_of_checkpoint", key)
            else:
                flag("projection_without_scoped_raw", key)

    expected = set(raw_rows) - quarantined
    for key in sorted(expected - projected_keys):
        flag("missing_projection", key)
    missing_tokens = sorted(set(contracts) - observed_tokens)
    if missing_tokens:
        counter["contracts_without_scoped_raw"] = len(missing_tokens)
    # Re-hash inputs, detecting accidental mutation while the evidence is read.
    for shard, spec in zip(shard_paths, specs):
        if _sha(shard) != spec["sha256"] or any(
            Path(str(shard) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")
        ):
            raise EvidenceError("journal snapshot changed while reading")
    if _sha(projection) != projection_spec["sha256"] or _sha(path) != manifest_digest:
        raise EvidenceError("manifest or projection snapshot changed while reading")
    informational = {"raw_rows", "projection_rows", "repeated_source_identity", "carried_oi_not_reconciled"}
    gaps = {k: v for k, v in counter.items() if k not in informational and v}
    complete = bool(expected) and matched == expected and not gaps
    return {
        "status": "SCOPED_SOURCE_PROJECTION_MATCH" if complete else "SCOPED_RECONCILIATION_INCOMPLETE",
        "scope": {"underlying": symbol, "expiry": expiry, "start_ns": start, "end_ns": end,
                  "checkpoint_sequence": checkpoint, "declared_retention_floor_ns": floor},
        "manifest_sha256": manifest_digest,
        "unique_expected_source_identities": len(expected), "matched_source_identities": len(matched),
        "counts": dict(counter), "contracts_without_scoped_raw": missing_tokens, "findings": findings,
        "scope_attestation_verified_externally": False,
        "native_iv_values_independently_validated": False,
        "historical_strategy_accepted": False, "production_certified": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    try:
        result = reconcile(args.manifest)
    except (OSError, ValueError, TypeError, OverflowError, sqlite3.Error, csv.Error) as exc:
        print(json.dumps({"status": "INVALID_EVIDENCE", "error": str(exc)}))
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["status"] == "SCOPED_SOURCE_PROJECTION_MATCH" else 1


if __name__ == "__main__":
    raise SystemExit(main())
