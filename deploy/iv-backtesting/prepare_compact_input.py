"""Prepare single-session compact IV inputs from closed, SHA-pinned copies.

Detached research host only. No live database, evaluator, broker or replay.
The qualified worker remains responsible for independent admission/preflight.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack, closing
from datetime import date
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import shutil
import sqlite3
import stat
import tempfile

from app.backtesting import iv_archive_readiness as archive
from app.backtesting import iv_full_day as full

CONTRACT = "iv-compact-session-input-v1"
MAX_FILE = 1024**3
MIN_FREE = 4 * 1024**3
BATCH = 32
IV_NAME = "iv.sqlite3"
FUTURES_NAME = "futures.sqlite3"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def check_space(root, reserve=MIN_FREE):
    if shutil.disk_usage(root).free < reserve:
        raise ValueError("compact input disk reserve reached")


def digest_row(digest, row):
    # Explicit projection is untyped SQLite, so values (including NULL,
    # duplicates and invalid/non-native IV) are preserved without coercion.
    encoded = canonical(list(row))
    digest.update(len(encoded).to_bytes(8, "big"))
    digest.update(encoded)


def count_projection(db, table, columns, budget):
    digest = sha256()
    count = 0
    for row in db.execute("SELECT " + ",".join(columns) + " FROM " + table + " ORDER BY rowid"):
        budget.check()
        count += 1
        if count > full.MAX_ROWS:
            raise ValueError("compact verification row bound exceeded")
        digest_row(digest, row)
    return {"rows": count, "ordered_projection_sha256": digest.hexdigest()}


def copy_projection(src, dst, root, table, columns, where, args, budget):
    # Columns/table are internal constants, not user-supplied identifiers.
    projection = ",".join(columns)
    dst.execute("CREATE TABLE " + table + " (" + projection + ")")
    digest = sha256()
    count = 0
    cursor = src.execute("SELECT " + projection + " FROM " + table + " WHERE " + where, args)
    insert = "INSERT INTO " + table + " VALUES (" + ",".join("?" for _ in columns) + ")"
    while True:
        budget.check()
        rows = cursor.fetchmany(BATCH)
        if not rows:
            break
        for row in rows:
            budget.row()
            count += 1
            if count > full.MAX_ROWS:
                raise ValueError("compact projection row bound exceeded")
            digest_row(digest, row)
        dst.executemany(insert, (tuple(row) for row in rows))
        check_space(root)
    return {"rows": count, "ordered_projection_sha256": digest.hexdigest()}


def destination(stack, path, budget):
    db = stack.enter_context(closing(sqlite3.connect(path)))
    db.execute("PRAGMA page_size=4096")
    db.execute("PRAGMA journal_mode=DELETE")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA cache_size=-4096")
    db.execute("PRAGMA temp_store=FILE")
    db.execute("PRAGMA max_page_count=" + str(MAX_FILE // 4096))
    db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 2 * 1024 * 1024)
    db.set_progress_handler(budget.progress, 10000)
    return db


def file_sha(path, budget):
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            budget.check()
            digest.update(chunk)
    return digest.hexdigest()


def sync_file(path):
    with path.open("rb") as stream:
        os.fsync(stream.fileno())


def save_json(path, obj):
    raw = canonical(obj) + b"\n"
    with path.open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    return sha256(raw).hexdigest()


def closed_path(root, name):
    path = full.safe_path(root, name)
    if any(os.path.lexists(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal")):
        raise ValueError("input has SQLite sidecars: " + name)
    return path


def prepare(source_root, output_root, *, session, iv_db, iv_sha256, futures_db, futures_sha256, index):
    if not isinstance(session, str) or date.fromisoformat(session).isoformat() != session:
        raise ValueError("explicit canonical session date required")
    day = date.fromisoformat(session)
    if index not in (*full.SYMBOLS, "BOTH"):
        raise ValueError("NIFTY/BANKNIFTY only")
    symbols = full.SYMBOLS if index == "BOTH" else (index,)
    source = archive.root_path(source_root)
    output = archive.root_path(output_root)
    if source.is_relative_to(output) or output.is_relative_to(source):
        raise ValueError("distinct, non-overlapping detached source and output roots required")
    info = output.stat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError("private mode-0700 output root owned by exporter required")
    if iv_db == futures_db:
        raise ValueError("distinct explicit pinned IV and futures sources required")
    budget = archive.Budget()
    target = output / ("iv-compact-" + session + "-" + index.lower())
    fd = os.open(output, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    stage = None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if target.exists() or target.is_symlink():
            raise ValueError("compact session already published; never overwrite")
        check_space(output, MIN_FREE + 2 * MAX_FILE)
        closed_path(source, iv_db)
        closed_path(source, futures_db)
        iv, iv_identity, _ = archive.pin(source, iv_db, iv_sha256, budget)
        future, future_identity, _ = archive.pin(source, futures_db, futures_sha256, budget)
        stage = Path(tempfile.mkdtemp(prefix=".iv-compact-", dir=output))
        start, end = full.bounds(day)
        marks = ",".join("?" for _ in symbols)
        with ExitStack() as stack:
            src = archive.open_db(stack, iv, budget)
            journal = archive.open_db(stack, future, budget)
            schema = archive.schemas(src)
            if any(schema[role] != "PRESENT" for role in ("option", "spot")):
                raise ValueError("source has no supported sampled IV/spot schema; raw ticks cannot supply native IV")
            if archive.schemas(journal)["future"] != "PRESENT":
                raise ValueError("source has no supported futures journal schema")
            option_columns = full.OPTION_COLUMNS
            if "native_iv_capture_digest" in {r[1] for r in src.execute("PRAGMA table_info(iv_option_observations)")}:
                option_columns += ("native_iv_capture_digest",)
            dst = destination(stack, stage / IV_NAME, budget)
            fdb = destination(stack, stage / FUTURES_NAME, budget)
            specs = (
                (src, dst, "iv_option_observations", option_columns,
                 "sampled_at_ns>=? AND sampled_at_ns<? AND underlying IN (" + marks + ")", (start, end, *symbols)),
                (src, dst, "iv_spot_observations", archive.SPOT_COLUMNS,
                 "received_at_ns>=? AND received_at_ns<? AND underlying IN (" + marks + ")", (start, end, *symbols)),
                (journal, fdb, "data_catalog", archive.JOURNAL_COLUMNS,
                 "source='shared-index-runner' AND timeframe='tick' AND json_extract(payload_json,'$.instrument_type')='future'"
                 " AND json_extract(payload_json,'$.underlying') IN (" + marks + ") AND timestamp_ns>=? AND timestamp_ns<?",
                 (*symbols, start, end)),
            )
            projections = {}
            for reader, writer, table, columns, where, args in specs:
                projections[table] = copy_projection(reader, writer, output, table, columns, where, args, budget)
            dst.execute("CREATE INDEX iv_sample_order ON iv_option_observations(sampled_at_ns,underlying,token,source_timestamp_ns)")
            dst.execute("CREATE INDEX iv_spot_order ON iv_spot_observations(received_at_ns,underlying,source_timestamp_ns)")
            fdb.execute("CREATE INDEX journal_source_time ON data_catalog(source,timeframe,timestamp_ns)")
            dst.commit()
            fdb.commit()
        for path in (stage / IV_NAME, stage / FUTURES_NAME):
            if path.stat().st_size > MAX_FILE:
                raise ValueError("compact file byte limit exceeded")
            full.safe_path(stage, path.name)  # regular independently stored, no sidecars
        check_space(output)
        with ExitStack() as stack:
            v = archive.open_db(stack, stage / IV_NAME, budget)
            f = archive.open_db(stack, stage / FUTURES_NAME, budget)
            for reader, table, columns in ((v, "iv_option_observations", option_columns),
                                           (v, "iv_spot_observations", archive.SPOT_COLUMNS),
                                           (f, "data_catalog", archive.JOURNAL_COLUMNS)):
                if count_projection(reader, table, columns, budget) != projections[table]:
                    raise ValueError("compact source/destination row identity mismatch")
        # Same reader as the worker; does not import or execute the evaluator.
        roles = {"iv_db": IV_NAME, "futures_db": FUTURES_NAME, "native_receipts_db": None}
        observed = archive.audit_session({n: stage / n for n in (IV_NAME, FUTURES_NAME)}, roles, day, budget, symbols=symbols)
        # Retain source pins and exact projected row digests; receipt references
        # are retained but no receipt bundle is fabricated or certified.
        for path, identity in ((iv, iv_identity), (future, future_identity)):
            if closed_path(source, path.name) != path or full.identity(path) != identity:
                raise ValueError("source changed during compact preparation")
        files = []
        for name in (IV_NAME, FUTURES_NAME):
            path = stage / name
            path.chmod(0o400)
            sync_file(path)
            files.append({"name": name, "kind": "SQLITE", "sha256": file_sha(path, budget)})
        manifest = {"contract": "iv-archive-readiness-manifest-v1", "files": files,
                    "sets": [{"id": "compact-session", **roles}]}
        manifest_sha = save_json(stage / "manifest.json", manifest)
        report = {"contract": CONTRACT, "status": "COMPACT_INPUTS_PREPARED",
                  "session": session, "indices": list(symbols),
                  "sources": {"iv": {"name": iv_db, "sha256": iv_sha256},
                              "futures": {"name": futures_db, "sha256": futures_sha256}},
                  "projections": projections, "manifest_sha256": manifest_sha,
                  "files": {x["name"]: {"sha256": x["sha256"], "bytes": (stage / x["name"]).stat().st_size} for x in files},
                  "coverage": observed, "native_receipt_bundle_supplied": False,
                  "runtime_parity": False, "replay_executed": False,
                  "live_feed_continuity_certified": False,
                  "authorizes_replay_orders_or_deployment": False}
        report_sha = save_json(stage / "preparation.json", report)
        for name in ("manifest.json", "preparation.json"):
            (stage / name).chmod(0o400)
            sync_file(stage / name)
        stage_fd = os.open(stage, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(stage_fd)
        finally:
            os.close(stage_fd)
        check_space(output)
        budget.check()
        # All writers honoring the exclusive directory lock see either no
        # session or the complete verified session. Never overwrite a result.
        if target.exists() or target.is_symlink():
            raise ValueError("compact session appeared during preparation")
        stage.rename(target)
        stage = None
        os.fsync(fd)
        return {"directory": str(target), "preparation_sha256": report_sha, **report}
    finally:
        if stage is not None:
            shutil.rmtree(stage)
        os.close(fd)


def reject_production_host():
    # This is an additional explicit guard for the known Algo-Trading VPS.
    # The off-host operator requirement still applies on any other machine.
    if any(os.path.lexists(path) for path in
           ("/srv/iv-replay", "/opt/Algo-Trading", "/var/lib/algo-trading")):
        raise ValueError("compact export prohibited on the production/replay host")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--detached-research-host-only", action="store_true", required=True)
    for arg in ("source-root", "output-root", "session", "iv-db", "iv-sha256", "futures-db", "futures-sha256"):
        p.add_argument("--" + arg, required=True)
    p.add_argument("--index", choices=(*full.SYMBOLS, "BOTH"), required=True)
    a = p.parse_args(argv)
    # Standalone resource fences. Do not use the live VPS for source preparation.
    for key, cap in ((resource.RLIMIT_AS, 768 * 1024**2), (resource.RLIMIT_FSIZE, MAX_FILE),
                     (resource.RLIMIT_CPU, 1800)):
        soft, hard = resource.getrlimit(key)
        bound = min([cap] + [n for n in (soft, hard) if n != resource.RLIM_INFINITY])
        resource.setrlimit(key, (bound, bound))
    try:
        reject_production_host()
        result = prepare(a.source_root, a.output_root, session=a.session, iv_db=a.iv_db,
                         iv_sha256=a.iv_sha256, futures_db=a.futures_db, futures_sha256=a.futures_sha256,
                         index=a.index)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError, sqlite3.Error) as exc:
        print(json.dumps({"contract": CONTRACT, "status": "BLOCKED", "reason": str(exc),
                          "replay_executed": False, "authorizes_replay_orders_or_deployment": False}, sort_keys=True))
        return 2
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
