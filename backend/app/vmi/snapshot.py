"""Atomic, read-only historical snapshot publisher and validator for VMI.

Design invariants:
- VMI never writes to, checkpoints, vacuums, or locks production recorder DBs.
- Snapshot publication extracts only bounded time windows with strict LIMITs
  using short read-only queries (?mode=ro, query_only=ON, busy_timeout=100ms).
- Snapshots are materialized as single-file journal_mode=DELETE SQLite files,
  validated (integrity_check + sha256), fsynced, and atomically renamed.
- Manifest is published LAST via os.replace() so partial files are never read.
- Readers acquire a lightweight lease file so active snapshots are not deleted
  while being read, and open finalized snapshots with ?mode=ro&immutable=1.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Iterator, Sequence
import uuid

SNAPSHOT_SCHEMA_VERSION = "vmi.snapshot.v1"


class SnapshotError(RuntimeError):
    """Base error for VMI snapshot operations."""


class SnapshotMissingError(SnapshotError):
    """Raised when no valid published snapshot is available."""


class SnapshotCorruptError(SnapshotError):
    """Raised when a published snapshot fails integrity or checksum validation."""


@dataclass(frozen=True, slots=True)
class SnapshotManifest:
    snapshot_id: str
    schema_version: str
    published_at_ns: int
    min_ts_ns: int
    max_ts_ns: int
    row_count: int
    sha256: str
    db_filename: str
    instruments: tuple[str, ...] = ("NIFTY", "BANKNIFTY")

    def to_json(self) -> str:
        data = asdict(self)
        data["instruments"] = list(self.instruments)
        return json.dumps(data, sort_keys=True)

    @classmethod
    def from_json(cls, raw: str) -> "SnapshotManifest":
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise SnapshotCorruptError("Snapshot manifest must be a JSON object")
        if data.get("schema_version") != SNAPSHOT_SCHEMA_VERSION:
            raise SnapshotCorruptError(f"Unsupported snapshot schema_version: {data.get('schema_version')}")
        return cls(
            snapshot_id=str(data["snapshot_id"]),
            schema_version=str(data["schema_version"]),
            published_at_ns=int(data["published_at_ns"]),
            min_ts_ns=int(data["min_ts_ns"]),
            max_ts_ns=int(data["max_ts_ns"]),
            row_count=int(data["row_count"]),
            sha256=str(data["sha256"]),
            db_filename=str(data["db_filename"]),
            instruments=tuple(data.get("instruments") or ("NIFTY", "BANKNIFTY")),
        )


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _fsync_file(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(str(directory), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _safe_snapshot_path(snapshot_dir: Path, filename: str) -> Path:
    if not filename or "/" in filename or "\\" in filename or ".." in filename or filename.startswith(".tmp_"):
        raise SnapshotCorruptError(f"Invalid snapshot filename: {filename!r}")
    resolved = (snapshot_dir / filename).resolve()
    if resolved.parent != snapshot_dir.resolve():
        raise SnapshotCorruptError("Snapshot path traversal rejected")
    return resolved


class SnapshotPublisher:
    """Publishes bounded, immutable read-only market-data snapshots for VMI."""

    def __init__(
        self,
        *,
        snapshot_dir: Path | str,
        max_rows_per_publish: int = 50_000,
        max_lookback_seconds: int = 7 * 86400,
        retain_snapshots: int = 3,
    ) -> None:
        self._dir = Path(snapshot_dir).resolve()
        self._dir.mkdir(parents=True, exist_ok=True)
        self._lease_dir = self._dir / ".leases"
        self._lease_dir.mkdir(parents=True, exist_ok=True)
        self._max_rows = max(100, min(200_000, int(max_rows_per_publish)))
        self._max_lookback_ns = max(60, int(max_lookback_seconds)) * 1_000_000_000
        self._retain = max(1, int(retain_snapshots))

    def publish_from_recorder_dbs(
        self,
        recorder_db_paths: Sequence[Path | str],
        *,
        instruments: Sequence[str] = ("NIFTY", "BANKNIFTY"),
        source: str = "angelone-live",
        now_ns: int | None = None,
    ) -> SnapshotManifest:
        """Extract a bounded window from recorder DBs (RO) and publish atomically."""
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        min_window_ns = max(1, ref_ns - self._max_lookback_ns)
        allowed_instruments = tuple(i for i in instruments if i in ("NIFTY", "BANKNIFTY"))
        if not allowed_instruments:
            allowed_instruments = ("NIFTY", "BANKNIFTY")

        rows: list[tuple[str, str, int, str]] = []
        remaining = self._max_rows

        for raw_path in recorder_db_paths:
            db_path = Path(raw_path)
            if not db_path.exists() or remaining <= 0:
                continue
            src_conn = None
            try:
                uri = f"{db_path.resolve().as_uri()}?mode=ro"
                src_conn = sqlite3.connect(uri, uri=True, timeout=0.25, check_same_thread=False)
                src_conn.execute("PRAGMA query_only=ON")
                src_conn.execute("PRAGMA busy_timeout=100")
                placeholders = ",".join("?" for _ in allowed_instruments)
                cur = src_conn.execute(
                    f"""
                    SELECT source, instrument, timestamp_ns, payload_json
                    FROM data_catalog
                    WHERE source = ?
                      AND instrument IN ({placeholders})
                      AND timestamp_ns >= ?
                      AND timestamp_ns <= ?
                    ORDER BY timestamp_ns DESC
                    LIMIT ?
                    """,
                    (source, *allowed_instruments, min_window_ns, ref_ns, remaining),
                )
                fetched = cur.fetchall()
                for r_source, r_inst, r_ts, r_payload in fetched:
                    rows.append((str(r_source), str(r_inst), int(r_ts), str(r_payload)))
                remaining -= len(fetched)
            except sqlite3.Error:
                continue
            finally:
                if src_conn is not None:
                    try:
                        src_conn.close()
                    except sqlite3.Error:
                        pass

        # Sort ascending for deterministic snapshot layout
        rows.sort(key=lambda r: r[2])
        return self.publish_rows(rows, instruments=allowed_instruments, now_ns=ref_ns)

    def publish_rows(
        self,
        rows: Sequence[tuple[str, str, int, str]],
        *,
        instruments: Sequence[str] = ("NIFTY", "BANKNIFTY"),
        now_ns: int | None = None,
    ) -> SnapshotManifest:
        """Materialize rows into an immutable single-file SQLite snapshot atomically."""
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        snapshot_id = f"{ref_ns}_{uuid.uuid4().hex[:12]}"
        db_filename = f"snapshot_{snapshot_id}.sqlite3"
        manifest_filename = f"snapshot_{snapshot_id}.manifest.json"
        tmp_db = self._dir / f".tmp_{snapshot_id}.sqlite3"
        tmp_manifest = self._dir / f".tmp_{snapshot_id}.manifest.json"
        final_db = self._dir / db_filename
        final_manifest = self._dir / manifest_filename

        conn = None
        try:
            conn = sqlite3.connect(str(tmp_db), timeout=2.0, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=DELETE")
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute(
                """
                CREATE TABLE data_catalog (
                    source TEXT NOT NULL,
                    instrument TEXT NOT NULL,
                    timestamp_ns INTEGER NOT NULL,
                    payload_json TEXT NOT NULL
                )
                """
            )
            if rows:
                conn.executemany(
                    "INSERT INTO data_catalog (source, instrument, timestamp_ns, payload_json) VALUES (?, ?, ?, ?)",
                    rows,
                )
            conn.execute(
                "CREATE INDEX idx_snapshot_lookup ON data_catalog(source, instrument, timestamp_ns)"
            )
            conn.commit()
            check_row = conn.execute("PRAGMA integrity_check").fetchone()
            if not check_row or str(check_row[0]).lower() != "ok":
                raise SnapshotCorruptError("Newly created snapshot failed integrity_check")
            conn.close()
            conn = None

            _fsync_file(tmp_db)
            digest = _sha256_file(tmp_db)
            min_ts = min((r[2] for r in rows), default=0)
            max_ts = max((r[2] for r in rows), default=0)
            manifest = SnapshotManifest(
                snapshot_id=snapshot_id,
                schema_version=SNAPSHOT_SCHEMA_VERSION,
                published_at_ns=ref_ns,
                min_ts_ns=min_ts,
                max_ts_ns=max_ts,
                row_count=len(rows),
                sha256=digest,
                db_filename=db_filename,
                instruments=tuple(instruments),
            )
            tmp_manifest.write_text(manifest.to_json(), encoding="utf-8")
            _fsync_file(tmp_manifest)

            # Atomic publish: DB first, manifest last
            os.replace(tmp_db, final_db)
            os.replace(tmp_manifest, final_manifest)
            _fsync_dir(self._dir)
            self._prune_old_snapshots()
            return manifest
        except Exception:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            for p in (tmp_db, tmp_manifest):
                try:
                    if p.exists():
                        p.unlink()
                except OSError:
                    pass
            raise

    def _is_leased(self, snapshot_id: str) -> bool:
        for lease in self._lease_dir.glob(f"{snapshot_id}.*.lease"):
            if lease.exists():
                return True
        return False

    def _prune_old_snapshots(self) -> None:
        manifests = sorted(
            [p for p in self._dir.glob("snapshot_*.manifest.json") if not p.name.startswith(".tmp_")],
            key=lambda p: p.stat().st_mtime_ns,
            reverse=True,
        )
        for old_manifest in manifests[self._retain :]:
            try:
                m = SnapshotManifest.from_json(old_manifest.read_text(encoding="utf-8"))
                if self._is_leased(m.snapshot_id):
                    continue
                db_path = _safe_snapshot_path(self._dir, m.db_filename)
                old_manifest.unlink(missing_ok=True)
                db_path.unlink(missing_ok=True)
            except (OSError, ValueError, SnapshotError):
                continue


@contextmanager
def open_verified_snapshot(
    snapshot_dir: Path | str,
    *,
    max_age_seconds: float | None = None,
    now_ns: int | None = None,
) -> Iterator[tuple[sqlite3.Connection, SnapshotManifest]]:
    """Validate and open the latest finalized snapshot in immutable read-only mode.

    Acquires a lease file for the duration of the context so the publisher will
    never delete the snapshot while a VMI reader is using it.
    """
    sdir = Path(snapshot_dir).resolve()
    if not sdir.exists():
        raise SnapshotMissingError(f"Snapshot directory does not exist: {sdir}")

    manifests = sorted(
        [p for p in sdir.glob("snapshot_*.manifest.json") if not p.name.startswith(".tmp_")],
        key=lambda p: p.name,
        reverse=True,
    )
    if not manifests:
        raise SnapshotMissingError("No published VMI snapshots found")

    latest_manifest_path = manifests[0]
    try:
        manifest = SnapshotManifest.from_json(latest_manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise SnapshotCorruptError(f"Invalid snapshot manifest: {exc}") from exc

    if max_age_seconds is not None:
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        age_sec = max(0.0, (ref_ns - manifest.published_at_ns) / 1_000_000_000)
        if age_sec > max_age_seconds:
            raise SnapshotMissingError(f"Latest snapshot is too old ({age_sec:.1f}s > {max_age_seconds:.1f}s)")

    db_path = _safe_snapshot_path(sdir, manifest.db_filename)
    if not db_path.exists():
        raise SnapshotMissingError(f"Snapshot DB file missing: {manifest.db_filename}")

    actual_sha = _sha256_file(db_path)
    if actual_sha != manifest.sha256:
        raise SnapshotCorruptError("Snapshot SHA-256 mismatch; refusing potentially corrupt snapshot")

    lease_dir = sdir / ".leases"
    lease_dir.mkdir(parents=True, exist_ok=True)
    lease_path = lease_dir / f"{manifest.snapshot_id}.{os.getpid()}.{uuid.uuid4().hex[:8]}.lease"
    lease_path.write_text(str(os.getpid()), encoding="utf-8")

    conn: sqlite3.Connection | None = None
    try:
        uri = f"{db_path.as_uri()}?mode=ro&immutable=1"
        conn = sqlite3.connect(uri, uri=True, timeout=0.5, check_same_thread=False)
        conn.execute("PRAGMA query_only=ON")
        check_row = conn.execute("PRAGMA integrity_check").fetchone()
        if not check_row or str(check_row[0]).lower() != "ok":
            raise SnapshotCorruptError("Snapshot SQLite integrity_check failed")
        yield conn, manifest
    except sqlite3.Error as exc:
        raise SnapshotCorruptError(f"Snapshot SQLite read error: {exc}") from exc
    finally:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        try:
            lease_path.unlink(missing_ok=True)
        except OSError:
            pass


def discover_recorder_shard_paths(base_db_path: str | Path, *, max_shards: int = 2) -> list[Path]:
    """Discover the newest daily recorder shards plus legacy base DB without scanning everything."""
    base = Path(base_db_path)
    candidates: list[Path] = []
    parent = base.parent
    if parent.exists():
        daily = sorted(
            parent.glob(f"{base.stem}_*.sqlite3"),
            key=lambda p: p.name,
            reverse=True,
        )
        for p in daily[: max(1, int(max_shards))]:
            if p.exists():
                candidates.append(p)
    if base.exists() and base not in candidates:
        candidates.append(base)
    return candidates


def main() -> int:
    import logging
    import sys
    from app.core.config import settings

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    log = logging.getLogger("algo.vmi.snapshot")

    if not settings.VMI_ENABLED or Path(settings.VMI_DISABLE_FLAG_PATH).exists():
        log.info("VMI snapshot publisher disabled; exiting cleanly.")
        return 0

    shard_paths = discover_recorder_shard_paths(settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB, max_shards=2)
    publisher = SnapshotPublisher(
        snapshot_dir=settings.VMI_SNAPSHOT_DIR,
        max_rows_per_publish=50_000,
        max_lookback_seconds=7 * 86400,
        retain_snapshots=3,
    )
    manifest = publisher.publish_from_recorder_dbs(shard_paths)
    log.info(
        "Published VMI snapshot %s (rows=%d, sources=%d)",
        manifest.snapshot_id,
        manifest.row_count,
        len(shard_paths),
    )
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())

