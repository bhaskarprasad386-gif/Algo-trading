"""Bounded off-market diagnostic sampling of daily shared-index journal shards.

This is reconnaissance, not an acceptance dataset: the operator must verify
owner/ATM boundaries and independent holdout provenance. Do not run at market
open. Only temporary standalone range copies are written, never journal rows.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from app.backtesting.early_impulse_acceptance import replay_manifest

IST = ZoneInfo("Asia/Kolkata")
NS = 10**9
STREAM = ("shared-index-runner", "tick")
MAX_ROWS = 200_000
MAX_RANGE = 300_000
MAX_PARTITIONS = 4
MAX_BYTES = 150_000_000
SQL_SECONDS = 45
UNDERLYINGS = ("NIFTY", "BANKNIFTY")


class SampleBlocked(ValueError):
    """Safe, fixed operator diagnostic reason (no raw journal values)."""


def _reason(exc):
    return str(exc) if isinstance(exc, SampleBlocked) else type(exc).__name__


def _emit(label, value):
    print(label, json.dumps(value, allow_nan=False), flush=True)


def _clock(ns):
    if type(ns) is not int or ns <= 0:
        return None
    try:
        return datetime.fromtimestamp(ns / NS, IST).isoformat()
    except (OverflowError, ValueError, OSError):
        return None


def _time_ns(day, hour, minute):
    return int(datetime(day.year, day.month, day.day, hour, minute, tzinfo=IST).timestamp()) * NS


def _deadline(connection):
    deadline = time.monotonic() + SQL_SECONDS
    connection.set_progress_handler(lambda: int(time.monotonic() > deadline), 2_000)
    return deadline


def _sequence_partitions(sequences):
    """Split only at large allocator discontinuities, never renumber arrivals."""
    if not sequences or len(sequences) > MAX_ROWS:
        raise SampleBlocked("empty or oversized time sample")
    ranges = []
    lo = prev = None
    count = 0
    for seq in sequences:
        if type(seq) is not int or seq <= 0 or (prev is not None and seq <= prev):
            raise SampleBlocked("invalid or duplicate durable sequence")
        if prev is not None and seq - prev >= MAX_RANGE:
            ranges.append((lo, prev, count))
            lo, count = seq, 0
        if lo is None:
            lo = seq
        count += 1
        if seq - lo + 1 > MAX_RANGE:
            raise SampleBlocked("oversized sequence span within partition")
        prev = seq
    ranges.append((lo, prev, count))
    if len(ranges) > MAX_PARTITIONS:
        raise SampleBlocked("too many allocator discontinuities in sample")
    return ranges


def _windows(first, last):
    """Fixed first/middle/last 8-minute samples, independent of outcomes."""
    end = last + 1
    span = 480 * NS
    starts = [first]
    if end - first >= 2 * span:
        if end - first >= 3 * span:
            starts.append(first + (end - first - span) // 2)
        starts.append(end - span)
    return [(start, min(start + span, end)) for start in starts]


def _copy_range(src, dest, lo, hi, selected):
    """Read complete arrival range from one SQLite snapshot, including late ticks."""
    deadline = _deadline(src)
    roles = defaultdict(set)
    counts = Counter()
    missing_clocks = n = total = 0
    first_wall = last_wall = None
    with closing(sqlite3.connect(dest)) as out:
        out.execute("CREATE TABLE data_catalog (source TEXT,instrument TEXT,timeframe TEXT,"
                    "timestamp_ns INTEGER,payload_json TEXT,sequence INTEGER PRIMARY KEY)")
        cursor = src.execute(
            "SELECT source,instrument,timeframe,timestamp_ns,payload_json,sequence "
            "FROM data_catalog INDEXED BY idx_data_catalog_source_instrument_timeframe_sequence "
            "WHERE source=? AND timeframe=? AND sequence BETWEEN ? AND ? "
            "ORDER BY sequence LIMIT ?", (*STREAM, lo, hi, MAX_ROWS + 1))
        while (batch := cursor.fetchmany(250)):
            n += len(batch)
            for _, key, _, _, raw, _ in batch:
                if not isinstance(raw, str):
                    raise SampleBlocked("invalid journal payload")
                total += len(raw.encode("utf-8"))
                if n > MAX_ROWS or total > MAX_BYTES or time.monotonic() > deadline:
                    raise SampleBlocked("bounded extraction limit")
                p = json.loads(raw)
                if not isinstance(p, dict):
                    raise SampleBlocked("invalid journal payload")
                kind, u = p.get("instrument_type"), p.get("underlying")
                if kind in ("index", "future") and u in UNDERLYINGS:
                    roles[u, kind].add((key, p.get("symbol"), p.get("expiry")))
                    counts[f"{u}:{kind}"] += 1
                w = p.get("received_at_wall_ns")
                if type(w) is int and w > 0:
                    first_wall = w if first_wall is None else min(first_wall, w)
                    last_wall = w if last_wall is None else max(last_wall, w)
                if not all(type(p.get(k)) is int and p[k] > 0 for k in (
                        "received_at_wall_ns", "received_at_monotonic_ns", "exchange_timestamp_ns")):
                    missing_clocks += 1
            out.executemany("INSERT INTO data_catalog VALUES (?,?,?,?,?,?)", batch)
        out.commit()
        actual = out.execute("SELECT MIN(sequence),MAX(sequence),COUNT(*) FROM data_catalog").fetchone()
    if actual != (lo, hi, n) or not selected <= n <= hi - lo + 1:
        raise SampleBlocked("range boundary or sequence integrity mismatch")
    summary = {"selected_by_time": selected, "sequence_rows": n, "extra_rows": n - selected,
               "range": [lo, hi], "unresolved_sequence_positions": hi - lo + 1 - n,
               "receive_wall": [_clock(first_wall), _clock(last_wall)], "missing_clocks": missing_clocks,
               "core_counts": dict(counts)}
    return summary, roles


def _segments(dest, label, lo, hi, roles):
    with dest.open("rb") as handle:
        sha = hashlib.file_digest(handle, "sha256").hexdigest()
    segments, blocked = [], []
    for u, cross in (("NIFTY", "BANKNIFTY"), ("BANKNIFTY", "NIFTY")):
        required = ((u, "index"), (u, "future"), (cross, "index"))
        if any(len(roles.get(role, ())) != 1 for role in required):
            blocked.append(u)
            continue
        mapping = {next(iter(roles[role]))[0]: name for role, name in
                   zip(required, ("spot", "future", "cross"))}
        if len(mapping) != 3:
            blocked.append(u)
            continue
        segments.append({"id": label + "-" + u, "underlying": u, "journal": dest.name,
                         "sha256": sha, "start_sequence": lo, "end_sequence": hi,
                         "roles": mapping, "option_pair": None})
    return segments, blocked


def sample_shard(path, day, work, emit=_emit):
    """Sample one shard; no database mutation, no inferred owner/ATM boundaries."""
    reports = []
    with closing(sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro",
                                 uri=True, timeout=2)) as src:
        src.execute("PRAGMA query_only=ON")
        _deadline(src)
        query = ("SELECT timestamp_ns FROM data_catalog WHERE source=? AND timeframe=? "
                 "AND timestamp_ns>=? AND timestamp_ns<? ORDER BY timestamp_ns ")
        args = (*STREAM, _time_ns(day, 9, 15), _time_ns(day, 15, 30))
        first = src.execute(query + "ASC LIMIT 1", args).fetchone()
        last = src.execute(query + "DESC LIMIT 1", args).fetchone()
        emit("COVERAGE", {"date": str(day), "first": _clock(first[0]) if first else None,
                          "last": _clock(last[0]) if last else None})
        if not first or not last:
            return reports
        for i, (start, end) in enumerate(_windows(first[0], last[0]), 1):
            label = f"{day}-{i}"
            try:
                _deadline(src)
                # Sequence discovery and range export use a single read snapshot
                # for each window, including WAL-committed records.
                src.execute("BEGIN")
                ids = [row[0] for row in src.execute(
                    "SELECT sequence FROM data_catalog WHERE source=? AND timeframe=? "
                    "AND timestamp_ns>=? AND timestamp_ns<? ORDER BY sequence LIMIT ?",
                    (*STREAM, start, end, MAX_ROWS + 1))]
                ranges = _sequence_partitions(ids)
                if len(ranges) > 1:
                    emit("SEQUENCE_PARTITIONS", {"id": label, "partitions": len(ranges),
                                                 "owner_boundary_verified": False})
                copies = []
                for j, (lo, hi, selected) in enumerate(ranges, 1):
                    part = f"{label}-{j}"
                    dest = work / (part + ".sqlite")
                    try:
                        summary, roles = _copy_range(src, dest, lo, hi, selected)
                        emit("EXACT_SHARD_RANGE", {"id": part, "source_time": [_clock(start), _clock(end)],
                                                  **summary})
                        copies.append((part, dest, lo, hi, roles))
                    except (ValueError, TypeError, OSError, sqlite3.Error) as exc:
                        emit("WINDOW_BLOCKED", {"id": part, "reason": _reason(exc)})
                        dest.unlink(missing_ok=True)
                src.rollback()  # release reader before replay
                for part, dest, lo, hi, roles in copies:
                    try:
                        segments, blocked = _segments(dest, part, lo, hi, roles)
                        if blocked:
                            emit("CORE_ROLES_BLOCKED", {"id": part, "underlyings": blocked})
                        if not segments:
                            continue
                        report = replay_manifest({"dataset_kind": "recorded", "minimum_move_bps": 0,
                                                  "segments": segments}, directory=work)
                        counts = {s["underlying"]: s["replay"]["counts"] for s in report["segments"]}
                        result = {"id": part, "status": report["evidence_status"],
                                  "profiles": report["profiles"], "counts": counts}
                        reports.append(result)
                        emit("REPLAY_WINDOW", result)
                    except (ValueError, TypeError, OSError, sqlite3.Error) as exc:
                        emit("WINDOW_BLOCKED", {"id": part, "reason": _reason(exc)})
                    finally:
                        dest.unlink(missing_ok=True)
            except (ValueError, TypeError, OSError, sqlite3.Error) as exc:
                emit("WINDOW_BLOCKED", {"id": label, "reason": _reason(exc)})
            finally:
                if src.in_transaction:
                    src.rollback()
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-journal", required=True, type=Path)
    args = parser.parse_args()
    with urlopen("http://127.0.0.1:8000/api/v1/market-data/live-health", timeout=5) as response:
        if json.load(response).get("market_session") != "CLOSED":
            raise SystemExit("MARKET_NOT_CONFIRMED_CLOSED")
    base = args.base_journal.resolve()
    today = datetime.now(IST).date()
    shards = []
    for path in base.parent.glob(base.stem + "_????_??_??" + base.suffix):
        try:
            day = date.fromisoformat(path.stem[-10:].replace("_", "-"))
        except ValueError:
            continue
        if day < today and path.is_file():
            shards.append((day, path))
    reports = []
    with TemporaryDirectory(prefix="early-impulse-sample-") as directory:
        for day, path in sorted(shards, reverse=True)[:3]:
            try:
                reports.extend(sample_shard(path, day, Path(directory)))
            except (OSError, ValueError, sqlite3.Error) as exc:
                _emit("SHARD_BLOCKED", {"date": str(day), "reason": _reason(exc)})
    _emit("RECORDED_REPLAY_DONE", {
        "windows_replayed": len(reports),
        "windows_with_comparable_outcomes": sum(
            r["status"] == "RECORDED_EVIDENCE_FOR_REVIEW" for r in reports),
        "accuracy_certified": False,
        "limitations": "diagnostic core-only samples; gaps censored; owner/ATM boundary not independently verified",
    })


if __name__ == "__main__":
    main()
