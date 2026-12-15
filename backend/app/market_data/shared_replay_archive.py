"""Offline, non-destructive journal audit and sealed archive handoff.

Run only under the canonical feed-owner lease. No broker imports, live
callback work, automatic pruning, or claim of complete pre-receipt history.
"""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
from time import monotonic

from app.backtesting.shared_replay_receipts import META, RECEIPTS, TRIGGER
from app.backtesting.historical_catalog import HistoricalRecord
from app.backtesting.market_data_replay import MarketDataReplay
from .feed_owner_lease import PRODUCTION_FEED_OWNER_LOCK
from .shared_replay_roster import read_roster, record_verified_archive, MAX_SHARDS

SOURCE = "shared-index-runner"
TIMEFRAME = "tick"
MAX_ROW_BYTES = 1024 * 1024
PAGE = 128
MAX_SEAL_BYTES = 64 * 1024


class ArchiveIntegrityError(RuntimeError):
    pass


def _deadline(seconds):
    if type(seconds) not in (int, float) or not 0 < seconds <= 3600:
        raise ValueError("archive deadline must be in (0,3600] seconds")
    return monotonic() + seconds


def _check(deadline):
    if monotonic() >= deadline:
        raise ArchiveIntegrityError("archive verification deadline exceeded")


def _regular(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ArchiveIntegrityError("archive input must be a regular file, not a symlink")
    return info


@contextmanager
def _offline_lease(path):
    if not path:
        raise ValueError("canonical owner lock is required")
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode) or os.fstat(fd).st_nlink != 1:
            raise ArchiveIntegrityError("unsafe owner lease file")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ArchiveIntegrityError("live feed owner is active; offline archive refused") from exc
        yield
    finally:
        os.close(fd)


@contextmanager
def _read_db(path, deadline):
    _check(deadline)
    before = _regular(path)
    with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=.2)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA cache_size=-2048")
        db.execute("PRAGMA temp_store=FILE")
        db.set_progress_handler(lambda: int(monotonic() >= deadline), 1000)
        db.execute("BEGIN")
        yield db
    after = _regular(path)
    if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino):
        raise ArchiveIntegrityError("source replaced during audit")


def _source_path(base, name):
    base = Path(base).absolute()
    suffix = base.suffix or ".sqlite3"
    pattern = re.escape(base.stem) + r"_\d{4}_\d{2}_\d{2}" + re.escape(suffix)
    if name != base.name and not re.fullmatch(pattern, name):
        raise ValueError("shard must belong to the configured journal")
    path = base.parent / name
    _regular(path)
    return base, path


def _logical_report(path, deadline, on_page=None):
    """Bounded row-key pages, each payload capped and verified individually."""
    try:
        with _read_db(path, deadline) as db:
            if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
                raise ArchiveIntegrityError("SQLite integrity check failed")
            names = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE name IN (?,?,?)", (META, RECEIPTS, TRIGGER),
            )}
            floor = tail = None
            if names:
                if names != {META, RECEIPTS, TRIGGER}:
                    raise ArchiveIntegrityError("partial receipt schema")
                meta = db.execute(f"SELECT legacy_through,tail FROM {META} WHERE singleton=1").fetchone()
                if (meta is None or any(type(x) is not int for x in meta)
                        or not 0 <= meta[0] <= meta[1]):
                    raise ArchiveIntegrityError("invalid receipt metadata")
                floor, tail = meta
            # Sequence allocation gaps are allowed, duplicates are not. SQL
            # uses a bounded deadline and disk-backed temporary sorting.
            duplicate = db.execute(
                "SELECT sequence FROM data_catalog WHERE source=? AND timeframe=? "
                "GROUP BY sequence HAVING count(*)>1 LIMIT 1", (SOURCE, TIMEFRAME),
            ).fetchone()
            if duplicate is not None:
                raise ArchiveIntegrityError("duplicate arrival sequence")
            count = covered = maximum = 0
            previous_rowid = -(2**63)
            logical = sha256()
            while True:
                _check(deadline)
                keys = db.execute(
                    "SELECT rowid,sequence,instrument,timestamp_ns,payload_hash,length(CAST(payload_json AS BLOB)) "
                    "FROM data_catalog WHERE rowid>? AND source=? AND timeframe=? ORDER BY rowid LIMIT ?",
                    (previous_rowid, SOURCE, TIMEFRAME, PAGE),
                ).fetchall()
                if not keys:
                    break
                for rowid, seq, instrument, timestamp, digest, size in keys:
                    _check(deadline)
                    if (type(seq) is not int or seq <= 0 or type(timestamp) is not int or timestamp <= 0
                            or not isinstance(instrument, str) or not instrument or
                            type(size) is not int or not 0 < size <= MAX_ROW_BYTES
                            or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
                        raise ArchiveIntegrityError("invalid or oversize canonical observation")
                    raw = db.execute(
                        "SELECT payload_json FROM data_catalog WHERE rowid=?", (rowid,),
                    ).fetchone()[0]
                    if sha256(raw.encode()).hexdigest() != digest:
                        raise ArchiveIntegrityError("canonical payload checksum mismatch")
                    payload = json.loads(raw)
                    if (not isinstance(payload, dict) or type(payload.get("timestamp_ns")) is not int
                            or payload["timestamp_ns"] != timestamp
                            or payload.get("instrument_type") not in {"index", "future", "option"}):
                        raise ArchiveIntegrityError("canonical observation identity invalid")
                    record = MarketDataReplay.to_market_record(
                        HistoricalRecord(SOURCE, instrument, TIMEFRAME, timestamp, payload, seq)
                    )
                    if record.instrument.value != instrument or record.timestamp_ns != timestamp:
                        raise ArchiveIntegrityError("canonical instrument identity mismatch")
                    # Hash exact identities/digests rather than allocating
                    # entire history. SQLite backup preserves rowid ordering.
                    logical.update(json.dumps([seq, instrument, timestamp, digest],
                                              separators=(",", ":")).encode() + b"\n")
                    count += 1
                    maximum = max(maximum, seq)
                    covered += int(floor is not None and seq > floor)
                    previous_rowid = rowid
                if on_page is not None:
                    on_page([row[1] for row in keys])
            if floor is not None:
                if tail != maximum:
                    raise ArchiveIntegrityError("receipt tail differs from observation maximum")
                anchor, receipt_count = floor, 0
                query = f"""SELECT r.sequence,r.previous_sequence,d.rowid,r.payload_hash,d.payload_hash
                    FROM {RECEIPTS} r LEFT JOIN data_catalog d
                    ON d.source=? AND d.timeframe=? AND d.instrument=r.instrument
                    AND d.timestamp_ns=r.timestamp_ns AND d.sequence=r.sequence
                    ORDER BY r.sequence"""
                for seq, predecessor, rowid, expected, actual in db.execute(query, (SOURCE, TIMEFRAME)):
                    _check(deadline)
                    if (type(seq) is not int or seq <= anchor or predecessor != anchor
                            or rowid is None or expected != actual):
                        raise ArchiveIntegrityError("receipt chain missing or changed")
                    anchor = seq
                    receipt_count += 1
                if receipt_count != covered or anchor != tail:
                    raise ArchiveIntegrityError("receipt count or tail mismatch")
            return {"records": count, "max_sequence": maximum, "receipt_covered": covered,
                    "legacy_unproven_completeness": count - covered, "proof_floor": floor,
                    "logical_sha256": logical.hexdigest()}
    except (sqlite3.Error, OSError, TypeError, ValueError, RecursionError) as exc:
        raise ArchiveIntegrityError(f"offline journal audit failed: {type(exc).__name__}") from exc


def _file_hash(path, deadline):
    # Seals cover one standalone database, never an unsealed WAL/journal.
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise ArchiveIntegrityError("archive has an unsealed SQLite sidecar")
    info = _regular(path)
    digest = sha256()
    with path.open("rb") as stream:
        while True:
            _check(deadline)
            chunk = stream.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    end = _regular(path)
    if (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns) != (
            end.st_dev, end.st_ino, end.st_size, end.st_mtime_ns):
        raise ArchiveIntegrityError("archive changed while hashing")
    return info.st_size, digest.hexdigest()


def _fsync_dir(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _install_no_replace(temporary, destination):
    temporary.chmod(0o400)
    with temporary.open("rb") as stream:
        os.fsync(stream.fileno())
    os.link(temporary, destination, follow_symlinks=False)  # never overwrite
    _fsync_dir(destination.parent)


def _ledger_evidence(base, source, deadline):
    ledger = base.with_name(f"{base.stem}_arrival_sequence.sqlite3")
    if not ledger.exists():
        return None, False, None
    with _read_db(ledger, deadline) as db:
        row = db.execute("SELECT stream_id FROM arrival_stream_identity WHERE singleton=1").fetchone()
        if row is None or not re.fullmatch(r"[0-9a-f]{32}", row[0]):
            raise ArchiveIntegrityError("invalid arrival stream identity")
        stream = row[0]
        roster = read_roster(db, stream)
        info = _regular(source)
        expected = roster[1].get(source.name) if roster else None
        if expected is not None and expected[:2] != (info.st_dev, info.st_ino):
            raise ArchiveIntegrityError("source shard differs from durable roster")
        # Validate the entire enrolled inventory before declaring roster
        # coverage. A forensic copy may still be useful when a peer is absent.
        complete = bool(roster and roster[0] and expected is not None)
        if complete:
            for name, (dev, ino, _) in roster[1].items():
                _check(deadline)
                try:
                    _, path = _source_path(base, name)
                    entry = _regular(path)
                    if (entry.st_dev, entry.st_ino) != (dev, ino):
                        complete = False
                        break
                except (OSError, ValueError, ArchiveIntegrityError):
                    complete = False
                    break
        return stream, complete, expected[2] if expected is not None else None


def _register_verified_copy(base, seal, deadline):
    if not seal["roster_verified"]:
        return  # legacy/forensic copy, not verified roster handoff evidence
    _check(deadline)
    ledger = base.with_name(f"{base.stem}_arrival_sequence.sqlite3")
    _regular(ledger)
    encoded = json.dumps(seal, sort_keys=True, separators=(",", ":")).encode()
    with closing(sqlite3.connect(ledger.absolute().as_uri() + "?mode=rw", uri=True, timeout=.2)) as db:
        db.execute("PRAGMA synchronous=FULL")
        with db:
            record_verified_archive(db, seal["stream_id"], seal, sha256(encoded).hexdigest())


def verify_shard(base, shard, *, lease_path=PRODUCTION_FEED_OWNER_LOCK, seconds=300):
    deadline = _deadline(seconds)
    with _offline_lease(lease_path):
        _, source = _source_path(base, shard)
        return _logical_report(source, deadline)


def verify_inventory(base, audit_directory, *, lease_path=PRODUCTION_FEED_OWNER_LOCK,
                     seconds=300, max_index_bytes=512 * 1024 * 1024):
    """Read all actual journal shards with disk-bounded global sequence uniqueness.

    A temporary SQLite primary-key index avoids retaining millions of sequence
    IDs or opening hundreds of live shard handles. It is never an authority
    for the live writer and is removed on clean completion.
    """
    if type(max_index_bytes) is not int or not 1024 * 1024 <= max_index_bytes <= 2 * 1024**3:
        raise ValueError("audit index budget must be between 1 MiB and 2 GiB")
    deadline = _deadline(seconds)
    base = Path(base).absolute()
    directory = Path(audit_directory).resolve(strict=True)
    if not directory.is_dir() or directory == base.parent.resolve():
        raise ValueError("provision a separate audit directory")
    with _offline_lease(lease_path):
        paths = []
        if base.exists() or base.is_symlink():
            paths.append(base)
        suffix = base.suffix or ".sqlite3"
        paths.extend(sorted(base.parent.glob(f"{base.stem}_????_??_??{suffix}")))
        if not paths or len(paths) > MAX_SHARDS:
            raise ArchiveIntegrityError("empty or excessive journal inventory")
        ledger = base.with_name(f"{base.stem}_arrival_sequence.sqlite3")
        known = None
        stream = None
        if ledger.exists() or ledger.is_symlink():
            with _read_db(ledger, deadline) as db:
                row = db.execute("SELECT stream_id FROM arrival_stream_identity WHERE singleton=1").fetchone()
                if row is None or not re.fullmatch(r"[0-9a-f]{32}", row[0]):
                    raise ArchiveIntegrityError("invalid arrival stream identity")
                stream = row[0]
                roster = read_roster(db, stream)
                if roster is not None:
                    if not roster[0]:
                        raise ArchiveIntegrityError("durable roster is fenced")
                    known = roster[1]
        actual = {p.name: p for p in paths}
        if known is not None:
            for name, (dev, ino, _) in known.items():
                path = actual.get(name)
                if path is None:
                    raise ArchiveIntegrityError("registered shard missing from inventory")
                info = _regular(path)
                if (info.st_dev, info.st_ino) != (dev, ino):
                    raise ArchiveIntegrityError("registered shard replaced in inventory")
        reports = []
        aggregate = sha256()
        with tempfile.TemporaryDirectory(prefix=".replay-audit-", dir=directory) as temporary:
            with closing(sqlite3.connect(Path(temporary) / "sequences.sqlite3")) as index:
                index.execute("PRAGMA journal_mode=OFF")
                index.execute("PRAGMA synchronous=OFF")
                index.execute("PRAGMA cache_size=-2048")
                page_size = index.execute("PRAGMA page_size").fetchone()[0]
                index.execute(f"PRAGMA max_page_count={max_index_bytes // page_size}")
                index.execute("CREATE TABLE seen(sequence INTEGER PRIMARY KEY)")
                def add_page(sequences):
                    _check(deadline)
                    try:
                        index.executemany("INSERT INTO seen VALUES(?)", ((seq,) for seq in sequences))
                    except sqlite3.IntegrityError as exc:
                        raise ArchiveIntegrityError("duplicate global arrival sequence across shards") from exc
                    except sqlite3.Error as exc:
                        raise ArchiveIntegrityError("global audit index capacity/write failure") from exc
                for path in paths:
                    _check(deadline)
                    _, source = _source_path(base, path.name)
                    report = _logical_report(source, deadline, on_page=add_page)
                    if known is not None:
                        if path.name in known:
                            if report["proof_floor"] != known[path.name][2]:
                                raise ArchiveIntegrityError("registered shard proof floor changed")
                        elif report["records"]:
                            raise ArchiveIntegrityError("unknown nonempty shard in enrolled inventory")
                    aggregate.update(json.dumps([path.name, report["logical_sha256"], report["records"]],
                                                separators=(",", ":")).encode() + b"\n")
                    reports.append({"shard": path.name, **report})
                _check(deadline)
        return {"stream_id": stream, "roster_verified": known is not None,
                "shards": reports, "records": sum(r["records"] for r in reports),
                "receipt_covered": sum(r["receipt_covered"] for r in reports),
                "legacy_unproven_completeness": sum(r["legacy_unproven_completeness"] for r in reports),
                "inventory_sha256": aggregate.hexdigest(), "global_sequence_unique": True}


def _read_seal(path):
    if _regular(path).st_size > MAX_SEAL_BYTES:
        raise ArchiveIntegrityError("oversize archive seal")
    result = json.loads(path.read_bytes())
    if not isinstance(result, dict) or result.get("version") != 1:
        raise ArchiveIntegrityError("invalid archive seal")
    return result


def verify_archive(artifact, *, seconds=300):
    """Fully verify an existing separate immutable archive (no live owner I/O)."""
    artifact = Path(artifact)
    deadline = _deadline(seconds)
    seal = _read_seal(artifact.with_suffix(artifact.suffix + ".seal.json"))
    size, digest = _file_hash(artifact, deadline)
    if size != seal.get("size") or digest != seal.get("sha256"):
        raise ArchiveIntegrityError("archive bytes differ from seal")
    if _logical_report(artifact, deadline) != seal.get("report"):
        raise ArchiveIntegrityError("archive logical contents differ from seal")
    return seal


def archive_shard(base, shard, archive_directory, *, lease_path=PRODUCTION_FEED_OWNER_LOCK, seconds=300):
    """Copy, verify, fsync, publish without overwrite; never delete source."""
    deadline = _deadline(seconds)
    with _offline_lease(lease_path):
        base, source = _source_path(base, shard)
        directory = Path(archive_directory).resolve(strict=True)
        if not directory.is_dir() or directory == source.parent.resolve():
            raise ValueError("provision a separate archive directory")
        source_info = _regular(source)
        stream, roster_verified, expected_floor = _ledger_evidence(base, source, deadline)
        report = _logical_report(source, deadline)
        if expected_floor is not None and report["proof_floor"] != expected_floor:
            raise ArchiveIntegrityError("source receipt coverage differs from durable roster")
        artifact = directory / (source.name + ".archive.sqlite3")
        seal_path = artifact.with_suffix(artifact.suffix + ".seal.json")
        expected = {"version": 1, "source": source.name, "stream_id": stream,
                    "source_device": source_info.st_dev, "source_inode": source_info.st_ino,
                    "roster_verified": roster_verified, "report": report}
        if seal_path.exists() or seal_path.is_symlink():
            seal = _read_seal(seal_path)
            if any(seal.get(key) != value for key, value in expected.items()):
                raise ArchiveIntegrityError("existing sealed archive belongs to different source")
            size, digest = _file_hash(artifact, deadline)
            if (size, digest) != (seal.get("size"), seal.get("sha256")):
                raise ArchiveIntegrityError("existing sealed archive is damaged")
            if _logical_report(artifact, deadline) != report:
                raise ArchiveIntegrityError("existing archive logical mismatch")
            _register_verified_copy(base, seal, deadline)
            return seal
        if not (artifact.exists() or artifact.is_symlink()):
            fd, temporary_name = tempfile.mkstemp(prefix=".archive-", suffix=".tmp", dir=directory)
            os.close(fd)
            temporary = Path(temporary_name)
            try:
                with closing(sqlite3.connect(source.absolute().as_uri() + "?mode=ro", uri=True, timeout=.2)) as src:
                    with closing(sqlite3.connect(temporary)) as dst:
                        src.backup(dst, pages=64, sleep=.01,
                                   progress=lambda *_: _check(deadline))
                        mode = dst.execute("PRAGMA journal_mode=DELETE").fetchone()
                        if mode != ("delete",):
                            raise ArchiveIntegrityError("archive is not a standalone database")
                if _logical_report(temporary, deadline) != report:
                    raise ArchiveIntegrityError("archive copy differs from source")
                _install_no_replace(temporary, artifact)
            finally:
                temporary.unlink(missing_ok=True)
        # Crash after artifact publication but before seal: verify the intact
        # copy again, never overwrite it, then safely finish the handoff.
        size, digest = _file_hash(artifact, deadline)
        if _logical_report(artifact, deadline) != report:
            raise ArchiveIntegrityError("unsealed archive differs from source")
        end = _regular(source)
        if (end.st_dev, end.st_ino) != (source_info.st_dev, source_info.st_ino):
            raise ArchiveIntegrityError("source replaced during archive handoff")
        seal = {**expected, "size": size, "sha256": digest}
        fd, name = tempfile.mkstemp(prefix=".seal-", suffix=".tmp", dir=directory)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "wb") as file:
                file.write(json.dumps(seal, sort_keys=True, separators=(",", ":")).encode())
                file.flush()
                os.fsync(file.fileno())
            _install_no_replace(temporary, seal_path)
        finally:
            temporary.unlink(missing_ok=True)
        _register_verified_copy(base, seal, deadline)
        return seal


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    for command in ("verify", "archive"):
        child = subs.add_parser(command)
        child.add_argument("--journal", required=True)
        child.add_argument("--shard", required=True)
        child.add_argument("--seconds", type=float, default=300)
        if command == "archive":
            child.add_argument("--archive-directory", required=True)
    inventory = subs.add_parser("verify-inventory")
    inventory.add_argument("--journal", required=True)
    inventory.add_argument("--audit-directory", required=True)
    inventory.add_argument("--seconds", type=float, default=300)
    inventory.add_argument("--max-index-bytes", type=int, default=512 * 1024 * 1024)
    check = subs.add_parser("verify-archive")
    check.add_argument("--artifact", required=True)
    check.add_argument("--seconds", type=float, default=300)
    args = parser.parse_args(argv)
    if args.command == "verify":
        result = verify_shard(args.journal, args.shard, seconds=args.seconds)
    elif args.command == "archive":
        result = archive_shard(args.journal, args.shard, args.archive_directory, seconds=args.seconds)
    elif args.command == "verify-inventory":
        result = verify_inventory(args.journal, args.audit_directory, seconds=args.seconds,
                                  max_index_bytes=args.max_index_bytes)
    else:
        result = verify_archive(args.artifact, seconds=args.seconds)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
