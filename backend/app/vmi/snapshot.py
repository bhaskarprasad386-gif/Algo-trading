"""Atomic, read-only historical snapshot publisher and validator for VMI.

Design invariants:
- VMI never writes to, checkpoints, vacuums, or locks production recorder DBs.
- Snapshot publication extracts only bounded time windows with strict per-instrument
  LIMITs using short read-only queries (?mode=ro, query_only=ON, busy_timeout=100ms).
- Single-instance execution protection via non-blocking fcntl.flock().
- CPU and disk pressure admission control defers snapshots under host load.
- Snapshots are materialized as single-file journal_mode=DELETE SQLite files,
  validated (integrity_check + sha256), fsynced, and atomically renamed.
- Manifest is published LAST via os.replace() so partial files are never read.
- Readers acquire a lightweight lease file so active snapshots are not deleted
  while being read, and open finalized snapshots with ?mode=ro&immutable=1.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time
from typing import Any, Iterator, Sequence
import uuid

SNAPSHOT_SCHEMA_VERSION = "vmi.snapshot.v1"
SNAPSHOT_STATUS_FILENAME = "snapshot_status.json"
SNAPSHOT_CURSORS_FILENAME = ".snapshot_cursors.json"


class SnapshotError(RuntimeError):
    """Base error for VMI snapshot operations."""


class SnapshotMissingError(SnapshotError):
    """Raised when no valid published snapshot is available."""


class SnapshotCorruptError(SnapshotError):
    """Raised when a published snapshot fails integrity or checksum validation."""


class SnapshotDeferredError(SnapshotError):
    """Raised when snapshot publication is deferred due to lock, CPU, or disk pressure."""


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


def read_snapshot_status(snapshot_dir: Path | str, *, now_ns: int | None = None) -> dict[str, Any]:
    sdir = Path(snapshot_dir)
    status_path = sdir / SNAPSHOT_STATUS_FILENAME
    ref_ns = now_ns if now_ns is not None else time.time_ns()
    data: dict[str, Any] = {
        "last_status": "UNKNOWN",
        "last_success_ns": None,
        "last_attempt_ns": None,
        "publish_duration_ms": None,
        "snapshot_age_seconds": None,
        "row_count": None,
        "defer_or_fail_reason": None,
    }
    if status_path.exists():
        try:
            loaded = json.loads(status_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                data.update(loaded)
        except (OSError, ValueError):
            pass
    if data.get("last_success_ns"):
        data["snapshot_age_seconds"] = round(
            max(0.0, (ref_ns - int(data["last_success_ns"])) / 1_000_000_000),
            2,
        )
    return data


def _write_snapshot_status(snapshot_dir: Path, status: dict[str, Any]) -> None:
    status_path = snapshot_dir / SNAPSHOT_STATUS_FILENAME
    tmp = snapshot_dir / f".tmp_{SNAPSHOT_STATUS_FILENAME}_{uuid.uuid4().hex[:8]}"
    try:
        tmp.write_text(json.dumps(status, sort_keys=True), encoding="utf-8")
        os.replace(tmp, status_path)
    except OSError:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def check_publish_admission(
    snapshot_dir: Path,
    *,
    max_cpu_load_ratio: float = 0.85,
    min_free_disk_mb: int = 256,
) -> tuple[bool, str | None, str | None]:
    """Check CPU load and free disk space before touching recorder DBs."""
    cpu_count = max(1, os.cpu_count() or 1)
    try:
        load_1m = os.getloadavg()[0]
    except OSError:
        load_1m = 0.0
    if (load_1m / cpu_count) >= max_cpu_load_ratio:
        return False, "DEFERRED_CPU_PRESSURE", f"CPU load ratio {load_1m / cpu_count:.2f} >= {max_cpu_load_ratio}"

    try:
        usage = shutil.disk_usage(snapshot_dir)
        free_mb = usage.free // (1024 * 1024)
        if free_mb < min_free_disk_mb:
            return False, "DEFERRED_DISK_PRESSURE", f"Free disk {free_mb}MB < {min_free_disk_mb}MB"
    except OSError:
        pass
    return True, None, None


def _extract_underlying(raw_instrument: str, payload: dict[str, Any]) -> str | None:
    """Strictly classify NIFTY vs BANKNIFTY; reject all other indices/stocks."""
    for candidate in (
        str(payload.get("underlying") or "").strip().upper(),
        raw_instrument.strip().upper(),
    ):
        if candidate in ("NIFTY", "BANKNIFTY"):
            return candidate
    sym = str(payload.get("symbol") or "").strip().upper()
    if sym.startswith("BANKNIFTY") or sym == "NIFTY BANK":
        return "BANKNIFTY"
    if sym.startswith("NIFTY") and not sym.startswith(("NIFTYNXT", "NIFTY500", "NIFTYMID", "NIFTYFIN", "NIFTYIT")):
        # Match NIFTY, NIFTY 50, NIFTY27JAN..., etc.
        if sym in ("NIFTY", "NIFTY 50", "NIFTY50") or (len(sym) > 5 and sym[5].isdigit()):
            return "NIFTY"
    return None


def _classify_segment(payload: dict[str, Any]) -> str:
    opt_type = payload.get("option_type")
    if opt_type in ("CE", "PE") and payload.get("strike") is not None:
        return "option"
    inst_type = str(payload.get("instrument_type") or "").upper()
    seg = str(payload.get("segment") or "").lower()
    if inst_type in ("FUTIDX", "FUT") or seg == "future":
        return "future"
    return "index"


def _resolve_lease_dir(snapshot_dir: Path, lease_dir: Path | str | None) -> Path:
    if lease_dir is not None:
        return Path(lease_dir).resolve()
    return (snapshot_dir.resolve().parent / "leases").resolve()


def _cleanup_stale_leases(lease_dir: Path, *, max_lease_age_seconds: float = 300.0, now_ns: int | None = None) -> None:
    if not lease_dir.exists():
        return
    ref_ns = now_ns if now_ns is not None else time.time_ns()
    max_age_ns = int(max(10.0, max_lease_age_seconds) * 1_000_000_000)
    for lease in lease_dir.glob("*.lease"):
        try:
            raw = lease.read_text(encoding="utf-8").strip()
            pid: int | None = None
            acquired_ns: int | None = None
            if raw.startswith("{"):
                data = json.loads(raw)
                pid = int(data.get("pid")) if data.get("pid") is not None else None
                acquired_ns = int(data.get("acquired_at_ns")) if data.get("acquired_at_ns") is not None else None
            elif raw.isdigit():
                pid = int(raw)

            expired = acquired_ns is not None and (ref_ns - acquired_ns) > max_age_ns
            pid_dead = False
            if pid is not None and pid > 0:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    pid_dead = True
                except PermissionError:
                    pid_dead = False
            if expired or pid_dead:
                lease.unlink(missing_ok=True)
        except (OSError, ValueError, TypeError):
            continue


class SnapshotPublisher:
    """Publishes bounded, immutable read-only market-data snapshots for VMI."""

    def __init__(
        self,
        *,
        snapshot_dir: Path | str,
        lease_dir: Path | str | None = None,
        max_rows_per_publish: int = 50_000,
        max_lookback_seconds: int = 7 * 86400,
        retain_snapshots: int = 3,
        max_cpu_load_ratio: float = 0.85,
        min_free_disk_mb: int = 256,
    ) -> None:
        self._dir = Path(snapshot_dir).resolve()
        self._dir.mkdir(parents=True, exist_ok=True)
        self._lease_dir = _resolve_lease_dir(self._dir, lease_dir)
        self._lease_dir.mkdir(parents=True, exist_ok=True)
        self._lock_file = self._dir / ".snapshot_publisher.lock"
        self._max_rows = max(100, min(200_000, int(max_rows_per_publish)))
        self._max_lookback_ns = max(60, int(max_lookback_seconds)) * 1_000_000_000
        self._retain = max(1, int(retain_snapshots))
        self._max_cpu_load_ratio = float(max_cpu_load_ratio)
        self._min_free_disk_mb = int(min_free_disk_mb)

    @contextmanager
    def _single_instance_lock(self) -> Iterator[None]:
        fh = self._lock_file.open("a+", encoding="utf-8")
        try:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise SnapshotDeferredError("DEFERRED_LOCK_HELD: another snapshot publisher is active") from exc
            yield
        finally:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            fh.close()

    def publish_from_recorder_dbs(
        self,
        recorder_db_paths: Sequence[Path | str],
        *,
        instruments: Sequence[str] = ("NIFTY", "BANKNIFTY"),
        source: str | None = None,
        now_ns: int | None = None,
        enforce_admission_guard: bool = False,
    ) -> SnapshotManifest:
        """Extract a bounded per-instrument & per-segment window from recorder DBs (RO)."""
        t0 = time.monotonic()
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        prev_status = read_snapshot_status(self._dir, now_ns=ref_ns)

        try:
            with self._single_instance_lock():
                if enforce_admission_guard:
                    ok, defer_status, reason = check_publish_admission(
                        self._dir,
                        max_cpu_load_ratio=self._max_cpu_load_ratio,
                        min_free_disk_mb=self._min_free_disk_mb,
                    )
                    if not ok:
                        _write_snapshot_status(
                            self._dir,
                            {
                                **prev_status,
                                "last_status": defer_status,
                                "last_attempt_ns": ref_ns,
                                "defer_or_fail_reason": reason,
                            },
                        )
                        raise SnapshotDeferredError(f"{defer_status}: {reason}")

                min_window_ns = max(1, ref_ns - self._max_lookback_ns)
                allowed_instruments = tuple(i for i in instruments if i in ("NIFTY", "BANKNIFTY"))
                if not allowed_instruments:
                    allowed_instruments = ("NIFTY", "BANKNIFTY")

                per_inst_budget = max(100, self._max_rows // len(allowed_instruments))
                buckets: dict[tuple[str, str], list[tuple[str, str, int, str]]] = {
                    (inst, seg): [] for inst in allowed_instruments for seg in ("index", "deriv")
                }
                scan_limit = min(15_000, self._max_rows)
                allowed_sources = (
                    {source}
                    if source
                    else {"shared-index-runner", "angelone-live", "angelone-live-1s", "shared-index-market-data"}
                )
                deadline_mono = t0 + 30.0

                cursors_path = self._dir / SNAPSHOT_CURSORS_FILENAME
                prev_cursors: dict[str, dict[str, Any]] = {}
                if cursors_path.exists():
                    try:
                        loaded_c = json.loads(cursors_path.read_text(encoding="utf-8"))
                        if isinstance(loaded_c, dict):
                            prev_cursors = loaded_c
                    except (OSError, ValueError):
                        prev_cursors = {}

                prev_manifest: SnapshotManifest | None = None
                for m_path in sorted(
                    [p for p in self._dir.glob("snapshot_*.manifest.json") if not p.name.startswith(".tmp_")],
                    key=lambda p: p.name,
                    reverse=True,
                ):
                    try:
                        cand_m = SnapshotManifest.from_json(m_path.read_text(encoding="utf-8"))
                        if cand_m.row_count > 0 and (self._dir / cand_m.db_filename).exists():
                            prev_manifest = cand_m
                            break
                    except (OSError, ValueError, SnapshotError):
                        continue

                new_cursors: dict[str, dict[str, Any]] = {}
                any_changed = False
                used_incremental_merge = False
                cursor_resets = 0
                new_rows_read = 0
                seen_keys: set[tuple[str, str, int, str]] = set()
                inst_list = list(allowed_instruments)

                for raw_path in recorder_db_paths:
                    if time.monotonic() >= deadline_mono:
                        break
                    db_path = Path(raw_path)
                    if not db_path.exists():
                        continue
                    try:
                        st = db_path.stat()
                    except OSError:
                        continue
                    shard_key = str(db_path.resolve())
                    prev_c = prev_cursors.get(shard_key)

                    src_conn = None
                    try:
                        uri = f"{db_path.resolve().as_uri()}?mode=ro"
                        src_conn = sqlite3.connect(uri, uri=True, timeout=0.25, check_same_thread=False)
                        src_conn.execute("PRAGMA query_only=ON")
                        src_conn.execute("PRAGMA busy_timeout=100")
                        max_row_res = src_conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM data_catalog").fetchone()
                        cur_max_rowid = int(max_row_res[0]) if max_row_res else 0

                        same_meta = (
                            prev_c is not None
                            and prev_manifest is not None
                            and int(prev_c.get("inode", -1)) == int(st.st_ino)
                            and prev_c.get("source") == source
                            and prev_c.get("instruments") == inst_list
                        )
                        unchanged = (
                            same_meta
                            and int(prev_c.get("size", -1)) == int(st.st_size)
                            and int(prev_c.get("mtime_ns", -1)) == int(st.st_mtime_ns)
                            and int(prev_c.get("max_rowid", -1)) == cur_max_rowid
                        )
                        if unchanged:
                            new_cursors[shard_key] = dict(prev_c)
                            continue

                        any_changed = True
                        incremental_ok = (
                            same_meta
                            and int(prev_c.get("size", -1)) <= int(st.st_size)
                            and int(prev_c.get("max_rowid", -1)) < cur_max_rowid
                        )

                        if incremental_ok:
                            prev_max_rowid = int(prev_c["max_rowid"])
                            cur = src_conn.execute(
                                """
                                SELECT source, instrument, timestamp_ns, payload_json
                                FROM data_catalog
                                WHERE rowid > ?
                                ORDER BY rowid ASC
                                LIMIT ?
                                """,
                                (prev_max_rowid, scan_limit),
                            )
                            used_incremental_merge = True
                        else:
                            cursor_resets += 1
                            cur = src_conn.execute(
                                """
                                SELECT source, instrument, timestamp_ns, payload_json
                                FROM data_catalog
                                ORDER BY rowid DESC
                                LIMIT ?
                                """,
                                (scan_limit,),
                            )

                        fetched = cur.fetchall()
                        new_rows_read += len(fetched)
                        for r_source, r_inst, r_ts, r_payload in fetched:
                            if str(r_source) not in allowed_sources:
                                continue
                            ts_val = int(r_ts)
                            if ts_val < min_window_ns or ts_val > ref_ns:
                                continue
                            try:
                                payload = json.loads(r_payload)
                            except (TypeError, ValueError):
                                continue
                            if not isinstance(payload, dict):
                                continue
                            underlying = _extract_underlying(str(r_inst), payload)
                            if underlying not in allowed_instruments:
                                continue
                            seg_class = "index" if _classify_segment(payload) == "index" else "deriv"
                            row_tuple = (str(r_source), underlying, ts_val, str(r_payload))
                            if row_tuple in seen_keys:
                                continue
                            seen_keys.add(row_tuple)
                            b_list = buckets[(underlying, seg_class)]
                            b_list.append(row_tuple)

                        new_cursors[shard_key] = {
                            "inode": int(st.st_ino),
                            "size": int(st.st_size),
                            "mtime_ns": int(st.st_mtime_ns),
                            "max_rowid": cur_max_rowid,
                            "source": source,
                            "instruments": inst_list,
                        }
                    except sqlite3.Error:
                        continue
                    finally:
                        if src_conn is not None:
                            try:
                                src_conn.close()
                            except sqlite3.Error:
                                pass

                if not any_changed and prev_manifest is not None:
                    dur_ms = round((time.monotonic() - t0) * 1000.0, 2)
                    _write_snapshot_status(
                        self._dir,
                        {
                            "last_status": "PUBLISHED",
                            "last_success_ns": ref_ns,
                            "last_attempt_ns": ref_ns,
                            "publish_duration_ms": dur_ms,
                            "row_count": prev_manifest.row_count,
                            "incremental_mode": "UNCHANGED_FAST_PATH",
                            "new_rows_read": 0,
                            "cursor_resets": 0,
                            "defer_or_fail_reason": None,
                        },
                    )
                    return prev_manifest

                if used_incremental_merge and prev_manifest is not None:
                    prev_db = self._dir / prev_manifest.db_filename
                    if prev_db.exists():
                        prev_conn = None
                        try:
                            prev_uri = f"{prev_db.resolve().as_uri()}?mode=ro&immutable=1"
                            prev_conn = sqlite3.connect(prev_uri, uri=True, timeout=0.5, check_same_thread=False)
                            prev_conn.execute("PRAGMA query_only=ON")
                            for r_source, r_inst, r_ts, r_payload in prev_conn.execute(
                                "SELECT source, instrument, timestamp_ns, payload_json FROM data_catalog ORDER BY timestamp_ns DESC"
                            ).fetchall():
                                ts_val = int(r_ts)
                                if ts_val < min_window_ns or ts_val > ref_ns:
                                    continue
                                underlying = str(r_inst)
                                if underlying not in allowed_instruments:
                                    continue
                                try:
                                    payload = json.loads(r_payload)
                                    seg_class = "index" if isinstance(payload, dict) and _classify_segment(payload) == "index" else "deriv"
                                except (TypeError, ValueError):
                                    seg_class = "index"
                                row_tuple = (str(r_source), underlying, ts_val, str(r_payload))
                                if row_tuple in seen_keys:
                                    continue
                                seen_keys.add(row_tuple)
                                buckets[(underlying, seg_class)].append(row_tuple)
                        except sqlite3.Error:
                            pass
                        finally:
                            if prev_conn is not None:
                                try:
                                    prev_conn.close()
                                except sqlite3.Error:
                                    pass

                rows: list[tuple[str, str, int, str]] = []
                for inst in allowed_instruments:
                    idx_rows = sorted(buckets[(inst, "index")], key=lambda r: r[2], reverse=True)
                    drv_rows = sorted(buckets[(inst, "deriv")], key=lambda r: r[2], reverse=True)
                    idx_cap = max(per_inst_budget // 2, per_inst_budget - len(drv_rows))
                    drv_cap = per_inst_budget - min(len(idx_rows), idx_cap)
                    rows.extend(idx_rows[:idx_cap])
                    rows.extend(drv_rows[:drv_cap])

                rows.sort(key=lambda r: r[2])
                if not rows and prev_manifest is not None:
                    _write_snapshot_status(
                        self._dir,
                        {
                            **prev_status,
                            "last_status": "SKIPPED_EMPTY_PRESERVED_PREVIOUS",
                            "last_attempt_ns": ref_ns,
                            "publish_duration_ms": round((time.monotonic() - t0) * 1000.0, 2),
                            "defer_or_fail_reason": f"0 rows matched in {len(recorder_db_paths)} shard(s); preserved snapshot {prev_manifest.snapshot_id}",
                        },
                    )
                    return prev_manifest

                manifest = self.publish_rows(rows, instruments=allowed_instruments, now_ns=ref_ns)
                try:
                    tmp_c = self._dir / f".tmp_{SNAPSHOT_CURSORS_FILENAME}_{uuid.uuid4().hex[:8]}"
                    tmp_c.write_text(json.dumps(new_cursors, sort_keys=True), encoding="utf-8")
                    os.replace(tmp_c, cursors_path)
                except OSError:
                    pass
                dur_ms = round((time.monotonic() - t0) * 1000.0, 2)
                _write_snapshot_status(
                    self._dir,
                    {
                        "last_status": "PUBLISHED",
                        "last_success_ns": ref_ns,
                        "last_attempt_ns": ref_ns,
                        "publish_duration_ms": dur_ms,
                        "row_count": manifest.row_count,
                        "incremental_mode": "INCREMENTAL_MERGE" if used_incremental_merge else "FULL_TAIL_SCAN",
                        "new_rows_read": new_rows_read,
                        "cursor_resets": cursor_resets,
                        "defer_or_fail_reason": None if manifest.row_count > 0 else f"0 rows matched in {len(recorder_db_paths)} shard(s)",
                    },
                )
                return manifest
        except SnapshotDeferredError as exc:
            if "DEFERRED_LOCK_HELD" in str(exc):
                _write_snapshot_status(
                    self._dir,
                    {
                        **prev_status,
                        "last_status": "DEFERRED_LOCK_HELD",
                        "last_attempt_ns": ref_ns,
                        "defer_or_fail_reason": str(exc)[:256],
                    },
                )
            raise
        except Exception as exc:
            _write_snapshot_status(
                self._dir,
                {
                    **prev_status,
                    "last_status": "FAILED",
                    "last_attempt_ns": ref_ns,
                    "publish_duration_ms": round((time.monotonic() - t0) * 1000.0, 2),
                    "defer_or_fail_reason": str(exc)[:256],
                },
            )
            raise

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
        _cleanup_stale_leases(self._lease_dir)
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
    lease_dir: Path | str | None = None,
    max_age_seconds: float | None = None,
    max_lease_age_seconds: float = 300.0,
    now_ns: int | None = None,
) -> Iterator[tuple[sqlite3.Connection, SnapshotManifest]]:
    """Validate and open the latest finalized snapshot in immutable read-only mode."""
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

    resolved_lease_dir = _resolve_lease_dir(sdir, lease_dir)
    resolved_lease_dir.mkdir(parents=True, exist_ok=True)
    _cleanup_stale_leases(resolved_lease_dir, max_lease_age_seconds=max_lease_age_seconds, now_ns=now_ns)
    lease_path = resolved_lease_dir / f"{manifest.snapshot_id}.{os.getpid()}.{uuid.uuid4().hex[:8]}.lease"
    lease_payload = json.dumps({
        "snapshot_id": manifest.snapshot_id,
        "pid": os.getpid(),
        "acquired_at_ns": now_ns if now_ns is not None else time.time_ns(),
    })
    fd = os.open(str(lease_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o640)
    try:
        os.write(fd, lease_payload.encode("utf-8"))
    finally:
        os.close(fd)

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


def discover_recorder_shard_paths(base_db_path: str | Path, *, max_shards: int = 7) -> list[Path]:
    """Discover the newest daily recorder shards plus legacy base DB (7 shards covers weekends/holidays)."""
    base = Path(base_db_path)
    candidates: list[Path] = []
    parent = base.parent
    if parent.exists():
        daily = sorted(
            [
                p
                for p in parent.glob(f"{base.stem}_*.sqlite3")
                if not p.name.endswith("_arrival_sequence.sqlite3")
                and ".consumer-checkpoints" not in p.name
            ],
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

    shard_paths = discover_recorder_shard_paths(settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB, max_shards=7)
    publisher = SnapshotPublisher(
        snapshot_dir=settings.VMI_SNAPSHOT_DIR,
        lease_dir=settings.VMI_LEASE_DIR,
        max_rows_per_publish=50_000,
        max_lookback_seconds=7 * 86400,
        retain_snapshots=3,
        max_cpu_load_ratio=settings.VMI_CPU_LOAD_LIMIT_RATIO,
    )
    try:
        manifest = publisher.publish_from_recorder_dbs(shard_paths, enforce_admission_guard=True)
    except SnapshotDeferredError as exc:
        log.warning("VMI snapshot deferred: %s", exc)
        return 0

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
