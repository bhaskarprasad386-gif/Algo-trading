"""Dedicated VMI SQLite persistence, bounded job queue, and secure image storage.

Keeps VMI writes completely separate from the live market-data recorder.
Enforces upload signature verification, decompression-bomb protection,
opaque filenames, path-traversal prevention, atomic file writes, bounded
persistent job queuing, disk-full protection, and retention limits.
"""
from __future__ import annotations

from dataclasses import dataclass
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable, TypeVar
import uuid

from PIL import Image, UnidentifiedImageError

from app.vmi.contracts import (
    AnalysisSource,
    AnalysisType,
    SupportedInstrument,
    SupportedTimeframe,
    VMIAnalysisResult,
    VMIJobRecord,
    VMIJobStatus,
    VMIJobType,
)

_ALLOWED_MIME_BY_FORMAT = {
    "PNG": "image/png",
    "JPEG": "image/jpeg",
    "WEBP": "image/webp",
}
_PIL_LIMIT_LOCK = threading.Lock()
_T = TypeVar("_T")


class ImageUploadSecurityError(ValueError):
    """Raised when an uploaded file fails security or format validation."""


class VMIDatabaseError(RuntimeError):
    """Raised on unrecoverable VMI SQLite errors."""


class VMIDiskFullError(VMIDatabaseError):
    """Raised when VMI storage encounters disk-full (ENOSPC) conditions."""


class VMIQueueFullError(RuntimeError):
    """Raised when the bounded VMI job queue has reached capacity."""


class VMIJobPayloadTooLargeError(ValueError):
    """Raised when a VMI job payload exceeds the configured byte limit."""


@dataclass(frozen=True, slots=True)
class ValidatedImage:
    data: bytes
    mime_type: str
    sha256: str
    width: int
    height: int


def _has_valid_magic_bytes(raw: bytes) -> bool:
    if raw.startswith(b"\x89PNG\r\n\x1a\n"):
        return True
    if raw.startswith(b"\xff\xd8\xff"):
        return True
    if len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return True
    return False


def validate_and_sanitize_image_upload(
    raw: bytes,
    *,
    max_bytes: int = 5 * 1024 * 1024,
    max_pixels: int = 16_000_000,
) -> ValidatedImage:
    """Verify magic bytes, reject SVG/executables/decompression bombs, and decode image."""
    if not raw:
        raise ImageUploadSecurityError("Empty upload payload")
    if len(raw) > max_bytes:
        raise ImageUploadSecurityError(f"File exceeds maximum allowed size ({max_bytes} bytes)")

    head = raw[:512].lstrip().lower()
    if head.startswith((b"<svg", b"<?xml", b"<html", b"<!doctype", b"#!", b"\x7felf", b"mz")):
        raise ImageUploadSecurityError("Rejected disallowed SVG, markup, script, or executable content")

    if not _has_valid_magic_bytes(raw):
        raise ImageUploadSecurityError("Invalid image signature; only PNG, JPEG, and WEBP are accepted")

    with _PIL_LIMIT_LOCK:
        prev_limit = Image.MAX_IMAGE_PIXELS
        Image.MAX_IMAGE_PIXELS = max_pixels
        try:
            with Image.open(io.BytesIO(raw)) as img:
                fmt = (img.format or "").upper()
                if fmt not in _ALLOWED_MIME_BY_FORMAT:
                    raise ImageUploadSecurityError(f"Unsupported image format: {fmt or 'UNKNOWN'}")
                img.verify()
            with Image.open(io.BytesIO(raw)) as img:
                width, height = img.size
                if width <= 0 or height <= 0 or (width * height) > max_pixels:
                    raise ImageUploadSecurityError(
                        f"Image dimensions {width}x{height} exceed pixel limit ({max_pixels})"
                    )
                img.load()
        except Image.DecompressionBombError as exc:
            raise ImageUploadSecurityError("Rejected potential decompression bomb image") from exc
        except (UnidentifiedImageError, OSError, ValueError) as exc:
            if isinstance(exc, ImageUploadSecurityError):
                raise
            raise ImageUploadSecurityError(f"Malformed or unreadable image: {exc}") from exc
        finally:
            Image.MAX_IMAGE_PIXELS = prev_limit

    sha = hashlib.sha256(raw).hexdigest()
    return ValidatedImage(
        data=raw,
        mime_type=_ALLOWED_MIME_BY_FORMAT[fmt],
        sha256=sha,
        width=width,
        height=height,
    )


def _is_disk_full_error(exc: BaseException) -> bool:
    if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
        return True
    msg = str(exc).lower()
    return any(tok in msg for tok in ("database or disk is full", "disk full", "no space left"))


def _is_sqlite_lock_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    return any(tok in msg for tok in ("database is locked", "database table is locked", "busy"))


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    tmp = target.with_name(f".tmp_{target.name}_{uuid.uuid4().hex[:8]}")
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
    except OSError as exc:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        if _is_disk_full_error(exc):
            raise VMIDiskFullError(f"Disk full while writing VMI artifact {target.name}") from exc
        raise VMIDatabaseError(f"Failed to write VMI artifact {target.name}: {exc}") from exc


class VMIStore:
    """Dedicated SQLite + opaque-file store for VMI analyses, jobs, and images."""

    def __init__(
        self,
        *,
        db_path: str | Path,
        upload_dir: str | Path,
        chart_dir: str | Path,
        retention_days: int = 7,
        read_only: bool = False,
        max_queue_size: int = 32,
        max_payload_bytes: int = 65_536,
        write_retry_attempts: int = 5,
    ) -> None:
        self._db_path = Path(db_path)
        self._read_only = bool(read_only)
        self._upload_dir = Path(upload_dir).resolve()
        self._chart_dir = Path(chart_dir).resolve()
        if not self._read_only:
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
            self._upload_dir.mkdir(parents=True, exist_ok=True)
            self._chart_dir.mkdir(parents=True, exist_ok=True)
        self._retention_days = max(1, int(retention_days))
        self._max_queue_size = max(1, int(max_queue_size))
        self._max_payload_bytes = max(1024, int(max_payload_bytes))
        self._write_retry_attempts = max(1, int(write_retry_attempts))
        self._lock = threading.Lock()

        if self._read_only:
            uri = f"{self._db_path.resolve().as_uri()}?mode=ro"
            self._conn = sqlite3.connect(uri, uri=True, timeout=1.0, check_same_thread=False)
            self._conn.execute("PRAGMA query_only=ON")
            self._conn.execute("PRAGMA busy_timeout=500")
        else:
            self._conn = sqlite3.connect(str(self._db_path), timeout=5.0, check_same_thread=False)
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=2000")
            self._init_schema()

    def _run_write_tx(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        if self._read_only:
            raise VMIDatabaseError("VMIStore opened in read-only mode")
        last_exc: Exception | None = None
        for attempt in range(self._write_retry_attempts):
            with self._lock:
                try:
                    result = fn(self._conn)
                    self._conn.commit()
                    return result
                except sqlite3.Error as exc:
                    try:
                        self._conn.rollback()
                    except sqlite3.Error:
                        pass
                    if _is_disk_full_error(exc):
                        raise VMIDiskFullError(f"VMI database disk full: {exc}") from exc
                    if _is_sqlite_lock_error(exc) and attempt + 1 < self._write_retry_attempts:
                        last_exc = exc
                    else:
                        raise VMIDatabaseError(f"VMI database write failed: {exc}") from exc
            time.sleep(min(0.15, 0.02 * (2 ** attempt)))
        raise VMIDatabaseError(f"VMI database locked after retries: {last_exc}")

    def _init_schema(self) -> None:
        def _create(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS vmi_analyses (
                    analysis_id TEXT PRIMARY KEY,
                    instrument TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    source TEXT NOT NULL,
                    analysis_type TEXT NOT NULL,
                    chart_timestamp_ns INTEGER NOT NULL,
                    analysis_timestamp_ns INTEGER NOT NULL,
                    image_hash TEXT NOT NULL,
                    provider TEXT NOT NULL,
                    model TEXT NOT NULL,
                    data_status TEXT NOT NULL,
                    bias TEXT NOT NULL,
                    confidence_score REAL NOT NULL,
                    research_only INTEGER NOT NULL DEFAULT 1,
                    chart_file_name TEXT,
                    result_json TEXT NOT NULL,
                    expires_at_ns INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_vmi_lookup
                ON vmi_analyses(instrument, timeframe, source, analysis_timestamp_ns DESC)
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS vmi_manual_uploads (
                    upload_id TEXT PRIMARY KEY,
                    analysis_id TEXT NOT NULL,
                    opaque_filename TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    byte_size INTEGER NOT NULL,
                    width INTEGER NOT NULL,
                    height INTEGER NOT NULL,
                    created_at_ns INTEGER NOT NULL,
                    expires_at_ns INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS vmi_jobs (
                    job_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    job_type TEXT NOT NULL,
                    status TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    instrument TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    analysis_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 2,
                    next_attempt_ns INTEGER NOT NULL DEFAULT 0,
                    dead_letter_reason TEXT,
                    last_error TEXT,
                    analysis_id TEXT,
                    duration_ms REAL,
                    snapshot_ref TEXT,
                    created_at_ns INTEGER NOT NULL,
                    updated_at_ns INTEGER NOT NULL,
                    started_at_ns INTEGER,
                    completed_at_ns INTEGER
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_vmi_jobs_sched
                ON vmi_jobs(status, priority DESC, next_attempt_ns ASC, created_at_ns ASC)
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS vmi_provider_events (
                    event_id TEXT PRIMARY KEY,
                    job_id TEXT,
                    provider TEXT NOT NULL,
                    model TEXT NOT NULL,
                    status TEXT NOT NULL,
                    error_class TEXT,
                    http_status INTEGER,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    latency_ms REAL,
                    detail TEXT,
                    created_at_ns INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS vmi_chart_metadata (
                    chart_id TEXT PRIMARY KEY,
                    analysis_id TEXT NOT NULL,
                    instrument TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    snapshot_ref TEXT,
                    candle_count INTEGER NOT NULL,
                    data_status TEXT NOT NULL,
                    image_sha256 TEXT NOT NULL,
                    byte_size INTEGER NOT NULL,
                    created_at_ns INTEGER NOT NULL
                )
                """
            )

        self._run_write_tx(_create)

    def _safe_resolve_under(self, base: Path, filename: str) -> Path:
        if not filename or "/" in filename or "\\" in filename or ".." in filename:
            raise ValueError("Invalid opaque filename")
        target = (base / filename).resolve()
        if target.parent != base:
            raise ValueError("Path traversal attempt rejected")
        return target

    def save_chart_png(self, analysis_id: str, png_bytes: bytes) -> str:
        safe_id = "".join(ch for ch in analysis_id if ch.isalnum())[:32] or uuid.uuid4().hex[:16]
        filename = f"{safe_id}.png"
        target = self._safe_resolve_under(self._chart_dir, filename)
        _atomic_write_bytes(target, png_bytes)
        return filename

    def save_staged_upload_file(self, img: ValidatedImage) -> tuple[str, str]:
        """Atomically persist a validated upload image under an opaque filename."""
        ext = {"image/png": "png", "image/jpeg": "jpg", "image/webp": "webp"}[img.mime_type]
        upload_id = uuid.uuid4().hex[:24]
        filename = f"{upload_id}.{ext}"
        target = self._safe_resolve_under(self._upload_dir, filename)
        _atomic_write_bytes(target, img.data)
        return upload_id, filename

    def read_staged_upload_bytes(self, filename: str) -> bytes:
        target = self._safe_resolve_under(self._upload_dir, filename)
        return target.read_bytes()

    def save_manual_upload(self, analysis_id: str, img: ValidatedImage, *, existing_filename: str | None = None) -> str:
        if existing_filename:
            filename = existing_filename
            upload_id = Path(filename).stem[:24]
        else:
            upload_id, filename = self.save_staged_upload_file(img)
        now_ns = time.time_ns()
        expires_ns = now_ns + self._retention_days * 86400 * 1_000_000_000

        def _insert(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT OR REPLACE INTO vmi_manual_uploads (
                    upload_id, analysis_id, opaque_filename, mime_type,
                    sha256, byte_size, width, height, created_at_ns, expires_at_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    upload_id,
                    analysis_id,
                    filename,
                    img.mime_type,
                    img.sha256,
                    len(img.data),
                    img.width,
                    img.height,
                    now_ns,
                    expires_ns,
                ),
            )

        self._run_write_tx(_insert)
        return filename

    def save_chart_metadata(
        self,
        *,
        analysis_id: str,
        instrument: SupportedInstrument,
        timeframe: SupportedTimeframe,
        snapshot_ref: str | None,
        candle_count: int,
        data_status: str,
        image_sha256: str,
        byte_size: int,
        created_at_ns: int | None = None,
    ) -> None:
        ts_ns = created_at_ns if created_at_ns is not None else time.time_ns()
        chart_id = uuid.uuid4().hex[:24]

        def _insert(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO vmi_chart_metadata (
                    chart_id, analysis_id, instrument, timeframe, snapshot_ref,
                    candle_count, data_status, image_sha256, byte_size, created_at_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    chart_id,
                    analysis_id,
                    instrument.value,
                    timeframe.value,
                    snapshot_ref,
                    int(candle_count),
                    data_status,
                    image_sha256,
                    int(byte_size),
                    ts_ns,
                ),
            )

        self._run_write_tx(_insert)

    def record_provider_event(
        self,
        *,
        job_id: str | None,
        provider: str,
        model: str,
        status: str,
        error_class: str | None = None,
        http_status: int | None = None,
        attempt: int = 0,
        latency_ms: float | None = None,
        detail: str | None = None,
        created_at_ns: int | None = None,
    ) -> None:
        ts_ns = created_at_ns if created_at_ns is not None else time.time_ns()
        event_id = uuid.uuid4().hex[:24]

        def _insert(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO vmi_provider_events (
                    event_id, job_id, provider, model, status, error_class,
                    http_status, attempt, latency_ms, detail, created_at_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    job_id,
                    provider[:64],
                    model[:128],
                    status[:32],
                    error_class[:64] if error_class else None,
                    http_status,
                    int(attempt),
                    latency_ms,
                    detail[:512] if detail else None,
                    ts_ns,
                ),
            )

        self._run_write_tx(_insert)

    def save_analysis(self, result: VMIAnalysisResult, *, chart_file_name: str | None = None) -> None:
        expires_ns = result.analysis_timestamp_ns + self._retention_days * 86400 * 1_000_000_000

        def _insert(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT OR REPLACE INTO vmi_analyses (
                    analysis_id, instrument, timeframe, source, analysis_type,
                    chart_timestamp_ns, analysis_timestamp_ns, image_hash,
                    provider, model, data_status, bias, confidence_score,
                    research_only, chart_file_name, result_json, expires_at_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    result.analysis_id,
                    result.instrument.value,
                    result.timeframe.value,
                    result.source.value,
                    result.analysis_type.value,
                    result.chart_timestamp_ns,
                    result.analysis_timestamp_ns,
                    result.image_hash,
                    result.provider.provider,
                    result.provider.model,
                    result.data_coverage.status.value,
                    result.bias,
                    result.confidence_score,
                    1 if result.research_only else 0,
                    chart_file_name,
                    result.model_dump_json(),
                    expires_ns,
                ),
            )

        self._run_write_tx(_insert)

    # ------------------------------------------------------------------
    # Bounded Persistent Job Queue
    # ------------------------------------------------------------------

    @staticmethod
    def _row_to_job(row: tuple[Any, ...]) -> VMIJobRecord:
        return VMIJobRecord(
            job_id=row[0],
            idempotency_key=row[1],
            job_type=VMIJobType(row[2]),
            status=VMIJobStatus(row[3]),
            priority=int(row[4]),
            instrument=SupportedInstrument(row[5]),
            timeframe=SupportedTimeframe(row[6]),
            analysis_type=AnalysisType(row[7]),
            attempt_count=int(row[8]),
            max_retries=int(row[9]),
            next_attempt_ns=int(row[10]),
            dead_letter_reason=row[11],
            last_error=row[12],
            analysis_id=row[13],
            duration_ms=float(row[14]) if row[14] is not None else None,
            snapshot_ref=row[15],
            created_at_ns=int(row[16]),
            updated_at_ns=int(row[17]),
            started_at_ns=int(row[18]) if row[18] is not None else None,
            completed_at_ns=int(row[19]) if row[19] is not None else None,
        )

    _JOB_SELECT_COLS = (
        "job_id, idempotency_key, job_type, status, priority, instrument, timeframe, "
        "analysis_type, attempt_count, max_retries, next_attempt_ns, dead_letter_reason, "
        "last_error, analysis_id, duration_ms, snapshot_ref, created_at_ns, updated_at_ns, "
        "started_at_ns, completed_at_ns"
    )

    def enqueue_job(
        self,
        *,
        idempotency_key: str,
        job_type: VMIJobType,
        instrument: SupportedInstrument,
        timeframe: SupportedTimeframe,
        analysis_type: AnalysisType = AnalysisType.FULL_STRUCTURE,
        payload: dict[str, Any] | None = None,
        max_retries: int = 2,
        now_ns: int | None = None,
    ) -> tuple[VMIJobRecord, bool]:
        """Enqueue a bounded job with idempotency and manual-over-auto priority.

        Returns (job_record, created_new).
        """
        payload_str = json.dumps(payload or {}, sort_keys=True)
        if len(payload_str.encode("utf-8")) > self._max_payload_bytes:
            raise VMIJobPayloadTooLargeError(
                f"VMI job payload exceeds limit ({self._max_payload_bytes} bytes)"
            )
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        priority = 100 if job_type == VMIJobType.MANUAL_UPLOAD else 10
        key = idempotency_key.strip()[:160]
        if len(key) < 4:
            raise ValueError("idempotency_key must be at least 4 characters")

        def _tx(conn: sqlite3.Connection) -> tuple[VMIJobRecord, bool]:
            existing = conn.execute(
                f"SELECT {self._JOB_SELECT_COLS} FROM vmi_jobs WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            if existing is not None:
                return self._row_to_job(existing), False

            active_count = conn.execute(
                "SELECT COUNT(*) FROM vmi_jobs WHERE status IN ('PENDING', 'RUNNING', 'DEFERRED')"
            ).fetchone()[0]

            if active_count >= self._max_queue_size:
                if job_type == VMIJobType.MANUAL_UPLOAD:
                    # Prefer deferring/cancelling lowest-priority PENDING auto job before rejecting manual upload
                    victim = conn.execute(
                        """
                        SELECT job_id FROM vmi_jobs
                        WHERE job_type = 'AUTO_CHART' AND status IN ('PENDING', 'DEFERRED')
                        ORDER BY created_at_ns ASC
                        LIMIT 1
                        """
                    ).fetchone()
                    if victim is not None:
                        conn.execute(
                            """
                            UPDATE vmi_jobs
                            SET status = 'CANCELLED', last_error = 'PREEMPTED_BY_MANUAL_JOB', updated_at_ns = ?
                            WHERE job_id = ?
                            """,
                            (ref_ns, victim[0]),
                        )
                    else:
                        raise VMIQueueFullError(
                            f"VMI job queue is full ({active_count}/{self._max_queue_size})"
                        )
                else:
                    raise VMIQueueFullError(
                        f"VMI auto job queue is full ({active_count}/{self._max_queue_size})"
                    )

            job_id = uuid.uuid4().hex[:24]
            conn.execute(
                """
                INSERT INTO vmi_jobs (
                    job_id, idempotency_key, job_type, status, priority,
                    instrument, timeframe, analysis_type, payload_json,
                    attempt_count, max_retries, next_attempt_ns,
                    created_at_ns, updated_at_ns
                ) VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    key,
                    job_type.value,
                    priority,
                    instrument.value,
                    timeframe.value,
                    analysis_type.value,
                    payload_str,
                    max(0, int(max_retries)),
                    ref_ns,
                    ref_ns,
                    ref_ns,
                ),
            )
            row = conn.execute(
                f"SELECT {self._JOB_SELECT_COLS} FROM vmi_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            assert row is not None
            return self._row_to_job(row), True

        return self._run_write_tx(_tx)

    def claim_next_job(self, *, now_ns: int | None = None) -> tuple[VMIJobRecord, dict[str, Any]] | None:
        ref_ns = now_ns if now_ns is not None else time.time_ns()

        def _tx(conn: sqlite3.Connection) -> tuple[VMIJobRecord, dict[str, Any]] | None:
            row = conn.execute(
                f"""
                SELECT {self._JOB_SELECT_COLS}, payload_json
                FROM vmi_jobs
                WHERE status IN ('PENDING', 'DEFERRED')
                  AND next_attempt_ns <= ?
                ORDER BY priority DESC, created_at_ns ASC
                LIMIT 1
                """,
                (ref_ns,),
            ).fetchone()
            if row is None:
                return None
            job_id = row[0]
            payload = json.loads(row[-1] or "{}")
            conn.execute(
                """
                UPDATE vmi_jobs
                SET status = 'RUNNING',
                    attempt_count = attempt_count + 1,
                    started_at_ns = ?,
                    updated_at_ns = ?
                WHERE job_id = ?
                """,
                (ref_ns, ref_ns, job_id),
            )
            updated = conn.execute(
                f"SELECT {self._JOB_SELECT_COLS} FROM vmi_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            assert updated is not None
            return self._row_to_job(updated), payload

        return self._run_write_tx(_tx)

    def complete_job(
        self,
        job_id: str,
        *,
        analysis_id: str | None,
        duration_ms: float,
        snapshot_ref: str | None = None,
        now_ns: int | None = None,
    ) -> None:
        ref_ns = now_ns if now_ns is not None else time.time_ns()

        def _tx(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                UPDATE vmi_jobs
                SET status = 'COMPLETED',
                    analysis_id = ?,
                    duration_ms = ?,
                    snapshot_ref = COALESCE(?, snapshot_ref),
                    completed_at_ns = ?,
                    updated_at_ns = ?,
                    last_error = NULL
                WHERE job_id = ?
                """,
                (analysis_id, round(float(duration_ms), 2), snapshot_ref, ref_ns, ref_ns, job_id),
            )

        self._run_write_tx(_tx)

    def fail_or_retry_job(
        self,
        job_id: str,
        *,
        error: str,
        retryable: bool,
        backoff_seconds: float,
        dead_letter_reason: str | None = None,
        duration_ms: float | None = None,
        now_ns: int | None = None,
    ) -> VMIJobStatus:
        ref_ns = now_ns if now_ns is not None else time.time_ns()

        def _tx(conn: sqlite3.Connection) -> VMIJobStatus:
            row = conn.execute(
                "SELECT attempt_count, max_retries FROM vmi_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            if row is None:
                return VMIJobStatus.FAILED
            attempt_count, max_retries = int(row[0]), int(row[1])
            if retryable and attempt_count <= max_retries:
                next_ns = ref_ns + int(max(0.1, backoff_seconds) * 1_000_000_000)
                conn.execute(
                    """
                    UPDATE vmi_jobs
                    SET status = 'DEFERRED',
                        next_attempt_ns = ?,
                        last_error = ?,
                        duration_ms = COALESCE(?, duration_ms),
                        updated_at_ns = ?
                    WHERE job_id = ?
                    """,
                    (next_ns, error[:512], duration_ms, ref_ns, job_id),
                )
                return VMIJobStatus.DEFERRED

            reason = (dead_letter_reason or ("MAX_RETRIES_EXCEEDED" if retryable else "NON_RETRYABLE_ERROR"))[:256]
            conn.execute(
                """
                UPDATE vmi_jobs
                SET status = 'FAILED',
                    dead_letter_reason = ?,
                    last_error = ?,
                    duration_ms = COALESCE(?, duration_ms),
                    completed_at_ns = ?,
                    updated_at_ns = ?
                WHERE job_id = ?
                """,
                (reason, error[:512], duration_ms, ref_ns, ref_ns, job_id),
            )
            return VMIJobStatus.FAILED

        return self._run_write_tx(_tx)

    def cancel_job(self, job_id: str, *, now_ns: int | None = None) -> bool:
        ref_ns = now_ns if now_ns is not None else time.time_ns()

        def _tx(conn: sqlite3.Connection) -> bool:
            cur = conn.execute(
                """
                UPDATE vmi_jobs
                SET status = 'CANCELLED', updated_at_ns = ?, completed_at_ns = ?
                WHERE job_id = ? AND status IN ('PENDING', 'DEFERRED')
                """,
                (ref_ns, ref_ns, job_id),
            )
            return (cur.rowcount or 0) > 0

        return self._run_write_tx(_tx)

    def recover_interrupted_jobs(self, *, now_ns: int | None = None) -> dict[str, int]:
        """Recover RUNNING jobs left behind after a worker crash/restart."""
        ref_ns = now_ns if now_ns is not None else time.time_ns()

        def _tx(conn: sqlite3.Connection) -> dict[str, int]:
            rows = conn.execute(
                "SELECT job_id, attempt_count, max_retries FROM vmi_jobs WHERE status = 'RUNNING'"
            ).fetchall()
            requeued = 0
            dead_lettered = 0
            for job_id, attempt_count, max_retries in rows:
                if int(attempt_count) <= int(max_retries):
                    conn.execute(
                        """
                        UPDATE vmi_jobs
                        SET status = 'PENDING',
                            next_attempt_ns = ?,
                            last_error = 'RECOVERED_AFTER_WORKER_RESTART',
                            updated_at_ns = ?
                        WHERE job_id = ?
                        """,
                        (ref_ns, ref_ns, job_id),
                    )
                    requeued += 1
                else:
                    conn.execute(
                        """
                        UPDATE vmi_jobs
                        SET status = 'FAILED',
                            dead_letter_reason = 'WORKER_INTERRUPTED_MAX_RETRIES',
                            last_error = 'Worker terminated while job was running',
                            completed_at_ns = ?,
                            updated_at_ns = ?
                        WHERE job_id = ?
                        """,
                        (ref_ns, ref_ns, job_id),
                    )
                    dead_lettered += 1
            return {"requeued": requeued, "dead_lettered": dead_lettered}

        return self._run_write_tx(_tx)

    def get_job(self, job_id: str) -> VMIJobRecord | None:
        with self._lock:
            row = self._conn.execute(
                f"SELECT {self._JOB_SELECT_COLS} FROM vmi_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
        return self._row_to_job(row) if row is not None else None

    def list_jobs(
        self,
        *,
        status: VMIJobStatus | None = None,
        limit: int = 25,
    ) -> list[VMIJobRecord]:
        bounded_limit = max(1, min(100, int(limit)))
        with self._lock:
            if status is not None:
                rows = self._conn.execute(
                    f"SELECT {self._JOB_SELECT_COLS} FROM vmi_jobs WHERE status = ? ORDER BY created_at_ns DESC LIMIT ?",
                    (status.value, bounded_limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    f"SELECT {self._JOB_SELECT_COLS} FROM vmi_jobs ORDER BY created_at_ns DESC LIMIT ?",
                    (bounded_limit,),
                ).fetchall()
        return [self._row_to_job(r) for r in rows]

    def queue_metrics(self, *, now_ns: int | None = None) -> dict[str, Any]:
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        counts = {s.value: 0 for s in VMIJobStatus}
        with self._lock:
            for st, cnt in self._conn.execute(
                "SELECT status, COUNT(*) FROM vmi_jobs GROUP BY status"
            ).fetchall():
                if st in counts:
                    counts[st] = int(cnt)
            oldest_row = self._conn.execute(
                "SELECT MIN(created_at_ns) FROM vmi_jobs WHERE status IN ('PENDING', 'DEFERRED')"
            ).fetchone()
        oldest_age_sec = 0.0
        if oldest_row and oldest_row[0] is not None:
            oldest_age_sec = round(max(0.0, (ref_ns - int(oldest_row[0])) / 1_000_000_000), 2)
        depth = counts["PENDING"] + counts["DEFERRED"] + counts["RUNNING"]
        return {
            "queue_depth": depth,
            "queue_max": self._max_queue_size,
            "oldest_pending_age_seconds": oldest_age_sec,
            "counts": counts,
        }

    def get_analysis(self, analysis_id: str) -> VMIAnalysisResult | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT result_json FROM vmi_analyses WHERE analysis_id = ?",
                (analysis_id,),
            ).fetchone()
        if row is None:
            return None
        return VMIAnalysisResult.model_validate_json(row[0])

    def get_chart_png_bytes(self, analysis_id: str) -> bytes | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT chart_file_name FROM vmi_analyses WHERE analysis_id = ?",
                (analysis_id,),
            ).fetchone()
        if row is None or not row[0]:
            return None
        try:
            target = self._safe_resolve_under(self._chart_dir, row[0])
        except ValueError:
            return None
        if not target.exists():
            return None
        return target.read_bytes()

    def list_analyses(
        self,
        *,
        instrument: SupportedInstrument | None = None,
        timeframe: SupportedTimeframe | None = None,
        source: AnalysisSource | None = None,
        limit: int = 25,
    ) -> list[VMIAnalysisResult]:
        clauses: list[str] = []
        params: list[Any] = []
        if instrument is not None:
            clauses.append("instrument = ?")
            params.append(instrument.value)
        if timeframe is not None:
            clauses.append("timeframe = ?")
            params.append(timeframe.value)
        if source is not None:
            clauses.append("source = ?")
            params.append(source.value)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        bounded_limit = max(1, min(100, int(limit)))
        params.append(bounded_limit)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT result_json FROM vmi_analyses {where} ORDER BY analysis_timestamp_ns DESC LIMIT ?",
                params,
            ).fetchall()
        return [VMIAnalysisResult.model_validate_json(r[0]) for r in rows]

    def prune_expired(self, *, now_ns: int | None = None) -> int:
        ref = now_ns if now_ns is not None else time.time_ns()

        def _prune(conn: sqlite3.Connection) -> int:
            old_charts = conn.execute(
                "SELECT analysis_id, chart_file_name FROM vmi_analyses WHERE expires_at_ns < ?",
                (ref,),
            ).fetchall()
            old_uploads = conn.execute(
                "SELECT upload_id, opaque_filename FROM vmi_manual_uploads WHERE expires_at_ns < ?",
                (ref,),
            ).fetchall()
            for _, fname in old_charts:
                if fname:
                    try:
                        p = self._safe_resolve_under(self._chart_dir, fname)
                        if p.exists():
                            p.unlink()
                    except (ValueError, OSError):
                        pass
            for _, fname in old_uploads:
                try:
                    p = self._safe_resolve_under(self._upload_dir, fname)
                    if p.exists():
                        p.unlink()
                except (ValueError, OSError):
                    pass
            cur1 = conn.execute("DELETE FROM vmi_analyses WHERE expires_at_ns < ?", (ref,))
            cur2 = conn.execute("DELETE FROM vmi_manual_uploads WHERE expires_at_ns < ?", (ref,))
            return (cur1.rowcount or 0) + (cur2.rowcount or 0)

        return self._run_write_tx(_prune)

    def check_health(self) -> bool:
        """Bounded SQLite liveness check for /health/ready."""
        try:
            with self._lock:
                row = self._conn.execute("SELECT 1 FROM vmi_jobs LIMIT 1").fetchone()
            return row is None or row[0] == 1
        except sqlite3.Error:
            return False

    def last_successful_analysis_ns(self) -> int | None:
        try:
            with self._lock:
                row = self._conn.execute(
                    "SELECT MAX(analysis_timestamp_ns) FROM vmi_analyses"
                ).fetchone()
            return int(row[0]) if row and row[0] is not None else None
        except sqlite3.Error:
            return None

    def close(self) -> None:
        with self._lock:
            self._conn.close()
