"""R1: durable, read-only-source inventory index (not archive integrity proof).

SQLite catalog lives in a separate research state directory. A failed refresh
cannot replace the last committed generation. No recorder DB is ever opened.
"""
from __future__ import annotations

from dataclasses import dataclass
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import os
import sqlite3

from .physical_archive_inventory import ArchiveCandidate
from .physical_manifest_inspector import InspectedManifest


class CatalogStoreError(RuntimeError):
    pass


_SCHEMA = """
CREATE TABLE IF NOT EXISTS generations(
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 created_at TEXT NOT NULL,
 candidate_count INTEGER NOT NULL,
 inspected_count INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshots(
 generation_id INTEGER NOT NULL REFERENCES generations(id),
 session TEXT NOT NULL,
 archive_format TEXT NOT NULL,
 database_name TEXT NOT NULL,
 snapshot_id TEXT NOT NULL,
 manifest_remote TEXT NOT NULL,
 manifest_sha256 TEXT,
 declared_records INTEGER,
 declared_bytes INTEGER,
 metadata_status TEXT NOT NULL CHECK(metadata_status IN ('DISCOVERED','METADATA_VALID')),
 payload_status TEXT NOT NULL DEFAULT 'UNVERIFIED' CHECK(payload_status = 'UNVERIFIED'),
 coverage_status TEXT NOT NULL DEFAULT 'UNKNOWN' CHECK(coverage_status = 'UNKNOWN'),
 PRIMARY KEY(generation_id, manifest_remote)
);
CREATE INDEX IF NOT EXISTS snapshots_date ON snapshots(generation_id, session);
"""


@dataclass(frozen=True)
class CatalogGeneration:
    generation_id: int
    candidates: int
    inspected: int


def _connect(path: Path) -> sqlite3.Connection:
    if path.is_symlink():
        raise CatalogStoreError("symlink catalog forbidden")
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and not path.is_file():
        raise CatalogStoreError("catalog path is not regular file")
    con = sqlite3.connect(path, timeout=10)
    con.execute("PRAGMA busy_timeout=10000")
    con.execute("PRAGMA foreign_keys=ON")
    con.executescript(_SCHEMA)
    return con


def publish_catalog(path: str | Path, candidates: tuple[ArchiveCandidate, ...],
                    inspected: tuple[InspectedManifest, ...] = (), *,
                    require_continuity: bool = False, guard=None) -> CatalogGeneration:
    """Atomically publish one immutable catalog generation, never raw data."""
    path = Path(path)
    if not all(type(c) is ArchiveCandidate and c.verified is False for c in candidates):
        raise CatalogStoreError("invalid discovery candidates")
    if len({c.manifest_remote for c in candidates}) != len(candidates):
        raise CatalogStoreError("duplicate discovered manifest")
    known = {c.manifest_remote: c for c in candidates}
    checked = {}
    for m in inspected:
        if not isinstance(m, InspectedManifest) or not m.metadata_valid or m.payload_sha256_verified or m.session_coverage_verified:
            raise CatalogStoreError("unsupported inspection evidence")
        c = known.get(m.manifest_remote)
        if c is None or c.session != m.session or c.archive_format.replace("physical-snapshots", "sqlite-physical") != m.archive_format:
            raise CatalogStoreError("inspection identity mismatch")
        if m.manifest_remote in checked:
            raise CatalogStoreError("duplicate inspection")
        checked[m.manifest_remote] = m
    with closing(_connect(path)) as con:
        try:
            con.execute("BEGIN IMMEDIATE")
            if require_continuity:
                if not checked or len(checked) != len(candidates):
                    raise CatalogStoreError("incomplete inspection")
                previous = dict(con.execute(
                    """SELECT manifest_remote, manifest_sha256 FROM snapshots
                       WHERE generation_id=(SELECT MAX(id) FROM generations)"""))
                current = {key: value.manifest_sha256 for key, value in checked.items()}
                if any(key not in current or (digest and current[key] != digest)
                       for key, digest in previous.items()):
                    raise CatalogStoreError("previous manifest missing or changed")
                if current == previous:
                    generation = con.execute("SELECT MAX(id) FROM generations").fetchone()[0]
                    con.rollback()
                    return CatalogGeneration(generation, len(candidates), len(checked))
            cur = con.execute("INSERT INTO generations(created_at,candidate_count,inspected_count) VALUES(?,?,?)",
                              (datetime.now(timezone.utc).isoformat(), len(candidates), len(checked)))
            generation = cur.lastrowid
            con.executemany(
                """INSERT INTO snapshots(generation_id,session,archive_format,database_name,snapshot_id,
                   manifest_remote,manifest_sha256,declared_records,declared_bytes,metadata_status)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                [(generation, c.session, c.archive_format, c.database, c.snapshot_id,
                  c.manifest_remote, checked[c.manifest_remote].manifest_sha256 if c.manifest_remote in checked else None,
                  checked[c.manifest_remote].declared_records if c.manifest_remote in checked else None,
                  checked[c.manifest_remote].declared_bytes if c.manifest_remote in checked else None,
                  "METADATA_VALID" if c.manifest_remote in checked else "DISCOVERED")
                 for c in candidates])
            if guard is not None and guard() is not True:
                raise CatalogStoreError("backup guard deferred catalog commit")
            con.commit()
        except BaseException:
            con.rollback()
            raise
    return CatalogGeneration(generation, len(candidates), len(checked))


def query_catalog(path: str | Path, *, start: str, end: str,
                  limit: int = 5000) -> dict:
    from datetime import date
    a, b = date.fromisoformat(start), date.fromisoformat(end)
    if b < a or (b-a).days > 3660 or type(limit) is not int or not 1 <= limit <= 10000:
        raise ValueError("invalid query range")
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise CatalogStoreError("catalog unavailable")
    uri = path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as con:
        row = con.execute("SELECT MAX(id) FROM generations").fetchone()
        if row is None or row[0] is None:
            raise CatalogStoreError("no committed catalog")
        generation = row[0]
        total = con.execute("SELECT COUNT(*) FROM snapshots WHERE generation_id=? AND session BETWEEN ? AND ?",
                            (generation, start, end)).fetchone()[0]
        records = con.execute(
            """SELECT session,archive_format,snapshot_id,manifest_remote,manifest_sha256,metadata_status,
                      payload_status,coverage_status,declared_records,declared_bytes
               FROM snapshots WHERE generation_id=? AND session BETWEEN ? AND ?
               ORDER BY session,archive_format,snapshot_id LIMIT ?""",
            (generation, start, end, limit)).fetchall()
    fields = ("session","archive_format","snapshot_id","manifest_remote","manifest_sha256","metadata_status",
              "payload_status","coverage_status","declared_records","declared_bytes")
    return {"generation": generation, "total": total, "truncated": total > len(records),
            "records": [dict(zip(fields, row)) for row in records],
            "archive_bytes_verified": False, "trading_calendar_validated": False}
