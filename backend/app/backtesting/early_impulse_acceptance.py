"""Read-only multi-segment Early Impulse replay evidence, not an accuracy certificate.

Only immutable, standalone copied SQLite journals are accepted. Exact contract
roles, segment boundaries, and file digests are supplied in a manifest; never
infer ATM identity or owner lifecycle from price levels. Nothing is written to
the journal or live runtime.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from typing import Any

from app.backtesting.early_impulse_replay import replay_early_impulse
from app.backtesting.historical_catalog import HistoricalRecord
from app.scanner.early_impulse_time_windows import HORIZONS

MAX_SEGMENTS = 256


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _positive_int(value: Any) -> bool:
    return type(value) is int and value > 0


def _file_identity(path: Path) -> tuple[int, int, int, int]:
    _require(path.is_file(), "journal must be a regular file")
    _require(not any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")),
             "journal must be a standalone offline snapshot without SQLite sidecars")
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def _digest(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            sha.update(block)
    return sha.hexdigest()


def _wilson(hits: int, n: int) -> dict | None:
    """Descriptive 95% Wilson interval; correlated signals are not IID proof."""
    if n == 0:
        return None
    z = 1.959963984540054
    p = hits / n
    den = 1 + z*z/n
    center = (p + z*z/(2*n))/den
    margin = z*math.sqrt(p*(1-p)/n + z*z/(4*n*n))/den
    return {"lower": max(0.0, center-margin), "upper": min(1.0, center+margin)}


def _aggregate(reports: list[dict]) -> dict:
    horizons = {}
    for h in HORIZONS:
        rows = [r["horizons"][str(h)] for r in reports]
        n = sum(r["evaluated"] for r in rows)
        censored = sum(r["censored"] for r in rows)
        hits = sum(r["directional_hits"] for r in rows)
        subtotal = sum(r["mean_signed_move_bps"]*r["evaluated"] for r in rows if r["evaluated"])
        horizons[str(h)] = {
            "evaluated": n, "censored": censored, "directional_hits": hits,
            "directional_hit_rate": hits/n if n else None,
            "censored_fraction": censored/(n+censored) if n+censored else None,
            "mean_signed_move_bps": subtotal/n if n else None,
            "descriptive_wilson_95": _wilson(hits, n),
        }
    return {"segment_count": len(reports),
            "admitted_signals": sum(r["counts"].get("admitted_signals", 0) for r in reports),
            "admitted_signals_with_usable_option_pair": sum(
                r["counts"].get("admitted_signals_with_usable_option_pair", 0) for r in reports),
            "segments_with_provider_history_exhaustion": sum(
                bool(r["counts"].get("provider_session_history_exhausted")) for r in reports),
            "horizons": horizons}


def replay_manifest(manifest: dict, *, directory: Path) -> dict:
    _require(isinstance(manifest, dict), "manifest must be an object")
    kind = manifest.get("dataset_kind")
    _require(kind in ("synthetic", "recorded"), "dataset_kind must be explicit")
    move = manifest.get("minimum_move_bps")
    _require(type(move) in (int, float) and math.isfinite(move) and move >= 0,
             "minimum_move_bps must be explicit, finite and nonnegative")
    segments = manifest.get("segments")
    _require(isinstance(segments, list) and 0 < len(segments) <= MAX_SEGMENTS,
             "manifest requires 1..256 segments")
    verified: dict[Path, tuple[tuple, str]] = {}
    ranges: dict[tuple[str, str], list[tuple[int, int]]] = defaultdict(list)
    wall_ranges: dict[str, list[tuple[int, int]]] = defaultdict(list)
    ids: set[str] = set()
    results: list[dict] = []
    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)

    for segment in segments:
        _require(isinstance(segment, dict), "segment must be an object")
        identity = segment.get("id")
        _require(isinstance(identity, str) and 0 < len(identity) <= 128 and identity not in ids,
                 "each segment requires one unique short id")
        ids.add(identity)
        underlying = segment.get("underlying")
        _require(underlying in ("NIFTY", "BANKNIFTY"), "invalid segment underlying")
        start, end = segment.get("start_sequence"), segment.get("end_sequence")
        _require(_positive_int(start) and _positive_int(end) and start <= end, "invalid explicit sequence range")
        filename, requested_sha = segment.get("journal"), segment.get("sha256")
        _require(isinstance(filename, str) and bool(filename), "journal path required")
        _require(isinstance(requested_sha, str) and len(requested_sha) == 64
                 and all(c in "0123456789abcdef" for c in requested_sha), "lowercase SHA256 required")
        path = (directory / filename).resolve(strict=True)
        file_id = _file_identity(path)
        if path not in verified:
            actual = _digest(path)
            _require(_file_identity(path) == file_id, "journal changed during digest")
            verified[path] = (file_id, actual)
        _require(verified[path] == (file_id, requested_sha), "journal digest mismatch or changed snapshot")
        key = (requested_sha, underlying)
        _require(all(end < a or start > b for a, b in ranges[key]), "overlapping sequence ranges for underlying")
        ranges[key].append((start, end))
        roles, pair = segment.get("roles"), segment.get("option_pair")
        _require(isinstance(roles, dict), "explicit canonical role mapping required")
        _require(pair is None or isinstance(pair, dict), "option_pair must be an explicit object or null")
        first_seq = last_seq = None
        first_wall = last_wall = None
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as connection:
            connection.execute("PRAGMA query_only=ON")
            cursor = connection.execute(
                "SELECT source,instrument,timeframe,timestamp_ns,payload_json,sequence FROM data_catalog "
                "WHERE source=? AND timeframe=? AND sequence BETWEEN ? AND ? ORDER BY sequence",
                ("shared-index-runner", "tick", start, end),
            )

            def rows():
                nonlocal first_seq, last_seq, first_wall, last_wall
                for source, instrument, timeframe, stamp, raw, sequence in cursor:
                    payload = json.loads(raw)
                    _require(isinstance(payload, dict), "journal payload must be an object")
                    if first_seq is None:
                        first_seq = sequence
                    last_seq = sequence
                    wall = payload.get("received_at_wall_ns")
                    if _positive_int(wall):
                        first_wall = wall if first_wall is None else min(first_wall, wall)
                        last_wall = wall if last_wall is None else max(last_wall, wall)
                    yield HistoricalRecord(source, instrument, timeframe, stamp, payload, sequence)

            report = replay_early_impulse(rows(), roles=roles, underlying=underlying,
                                          option_pair=pair, minimum_move_bps=move, dataset_kind=kind)
        _require(_file_identity(path) == file_id, "journal changed during replay")
        _require(first_seq == start and last_seq == end, "requested sequence boundaries missing")
        _require(first_wall is not None and last_wall is not None, "segment has no valid recorded wall clocks")
        _require(all(last_wall < a or first_wall > b for a, b in wall_ranges[underlying]),
                 "overlapping wall-time segments for underlying, even across copied shards")
        wall_ranges[underlying].append((first_wall, last_wall))
        # Merely declaring identities is not evidence that valid paired option
        # observations were available when signals were admitted.
        profile = ("CORE_ONLY" if pair is None else "EXACT_ATM_OBSERVED"
                   if report["counts"].get("selected_ce_records", 0) > 0
                   and report["counts"].get("selected_pe_records", 0) > 0
                   and report["counts"].get("admitted_signals_with_usable_option_pair", 0) > 0
                   else "EXACT_ATM_INSUFFICIENT")
        results.append({"id": identity, "journal_sha256": requested_sha,
                        "underlying": underlying, "sequence_range": [start, end], "receive_wall_range_ns": [first_wall, last_wall],
                        "profile": profile, "roles": roles, "replay": report})
        groups[(underlying, profile)].append(report)

    profiles = {f"{u}:{p}": _aggregate(reports) for (u, p), reports in sorted(groups.items())}
    comparable = {
        u: sorted(p for underlying, p in groups if underlying == u and p != "EXACT_ATM_INSUFFICIENT"
                  and profiles[f"{u}:{p}"]["segments_with_provider_history_exhaustion"] == 0
                  and all(profiles[f"{u}:{p}"]["horizons"][str(h)]["evaluated"] > 0 for h in HORIZONS))
        for u in ("NIFTY", "BANKNIFTY")
    }
    common = sorted(set(comparable["NIFTY"]) & set(comparable["BANKNIFTY"]))
    return {
        "dataset_kind": kind, "minimum_move_bps": move,
        "evidence_status": ("RECORDED_EVIDENCE_FOR_REVIEW" if kind == "recorded" and common
                            else "SYNTHETIC_ONLY" if kind == "synthetic" else "INSUFFICIENT_COMPARABLE_OUTCOMES"),
        "live_accuracy_verified": False, "calibration_accepted": False,
        "comparable_profiles_with_evaluated_outcomes": common,
        "segments": results, "profiles": profiles,
        "limitations": ["dataset origin and exact owner/ATM boundaries are operator-supplied",
                        "exact ATM reports mix admitted signals with and without usable option evidence; counts are separate",
                        "no execution, transaction costs or P&L",
                        "Wilson intervals are descriptive; overlapping signal horizons are correlated",
                        "no threshold fitting, holdout certification or automatic acceptance"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    args = parser.parse_args()
    path = args.manifest.resolve(strict=True)
    report = replay_manifest(json.loads(path.read_text(encoding="utf-8")), directory=path.parent)
    print(json.dumps(report, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
