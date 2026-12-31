"""Dedicated VMI SQLite persistence and secure image storage.

Keeps VMI writes completely separate from the live market-data recorder.
Enforces upload signature verification, decompression-bomb protection,
opaque filenames, path-traversal prevention, and retention limits.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any
import uuid

from PIL import Image, UnidentifiedImageError

from app.vmi.contracts import (
    AnalysisSource,
    SupportedInstrument,
    SupportedTimeframe,
    VMIAnalysisResult,
)

_ALLOWED_MIME_BY_FORMAT = {
    "PNG": "image/png",
    "JPEG": "image/jpeg",
    "WEBP": "image/webp",
}
_PIL_LIMIT_LOCK = threading.Lock()


class ImageUploadSecurityError(ValueError):
    """Raised when an uploaded file fails security or format validation."""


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


class VMIStore:
    """Dedicated SQLite + opaque-file store for VMI analyses and images."""

    def __init__(
        self,
        *,
        db_path: str | Path,
        upload_dir: str | Path,
        chart_dir: str | Path,
        retention_days: int = 7,
    ) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._upload_dir = Path(upload_dir).resolve()
        self._upload_dir.mkdir(parents=True, exist_ok=True)
        self._chart_dir = Path(chart_dir).resolve()
        self._chart_dir.mkdir(parents=True, exist_ok=True)
        self._retention_days = max(1, int(retention_days))
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self._db_path), timeout=5.0, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute(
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
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_vmi_lookup
                ON vmi_analyses(instrument, timeframe, source, analysis_timestamp_ns DESC)
                """
            )
            self._conn.execute(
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
            self._conn.commit()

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
        target.write_bytes(png_bytes)
        return filename

    def save_manual_upload(self, analysis_id: str, img: ValidatedImage) -> str:
        ext = {"image/png": "png", "image/jpeg": "jpg", "image/webp": "webp"}[img.mime_type]
        upload_id = uuid.uuid4().hex[:24]
        filename = f"{upload_id}.{ext}"
        target = self._safe_resolve_under(self._upload_dir, filename)
        target.write_bytes(img.data)
        now_ns = time.time_ns()
        expires_ns = now_ns + self._retention_days * 86400 * 1_000_000_000
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO vmi_manual_uploads (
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
            self._conn.commit()
        return filename

    def save_analysis(self, result: VMIAnalysisResult, *, chart_file_name: str | None = None) -> None:
        expires_ns = result.analysis_timestamp_ns + self._retention_days * 86400 * 1_000_000_000
        with self._lock:
            self._conn.execute(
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
            self._conn.commit()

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
        removed = 0
        with self._lock:
            old_charts = self._conn.execute(
                "SELECT analysis_id, chart_file_name FROM vmi_analyses WHERE expires_at_ns < ?",
                (ref,),
            ).fetchall()
            old_uploads = self._conn.execute(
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
            cur1 = self._conn.execute("DELETE FROM vmi_analyses WHERE expires_at_ns < ?", (ref,))
            cur2 = self._conn.execute("DELETE FROM vmi_manual_uploads WHERE expires_at_ns < ?", (ref,))
            self._conn.commit()
            removed = (cur1.rowcount or 0) + (cur2.rowcount or 0)
        return removed

    def close(self) -> None:
        with self._lock:
            self._conn.close()
