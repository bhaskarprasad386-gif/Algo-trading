"""Strict, read-only inventory normalization for existing Drive physical snapshots.

This module does not download, decompress, delete or publish any archive.
The caller supplies an already-read manifest and an explicit remote path.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import json
from pathlib import PurePosixPath
import re

_DB = re.compile(r"shared_index_observations_(\\d{4})_(\\d{2})_(\\d{2})\\.sqlite3\\Z")
_SHA = re.compile(r"[a-f0-9]{64}\\Z")
_ID = re.compile(r"[a-f0-9]{32}\\Z")
_ROOT = "AlgoTrading-Historical"
_MAX_MANIFEST = 1024 * 1024
_MAX_COMPONENT = 1 << 44  # metadata cap, NOT a memory allocation


class PhysicalArchiveError(ValueError):
    """Untrusted archive metadata is invalid or ambiguous."""


@dataclass(frozen=True)
class PhysicalComponent:
    filename: str
    remote: str
    uncompressed_bytes: int
    sha256: str


@dataclass(frozen=True)
class PhysicalSnapshot:
    session: str
    format: str
    database: str
    records: int
    captured_at: str
    manifest_remote: str
    components: tuple[PhysicalComponent, ...]


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise PhysicalArchiveError("duplicate manifest key")
        result[key] = value
    return result


def _reject_constant(value):
    raise PhysicalArchiveError("non-standard JSON number")


def _positive(value, *, allow_zero=False):
    return type(value) is int and (value >= 0 if allow_zero else value > 0) and value <= _MAX_COMPONENT


def parse_physical_snapshot(payload: bytes, *, manifest_remote: str) -> PhysicalSnapshot:
    """Validate a physical-v1/v2 manifest against its immutable Drive location.

    Checks declared uncompressed sizes/hashes and exact remote identities.
    It does NOT assert that remote bytes have been independently read back.
    """
    if not isinstance(payload, bytes) or not 0 < len(payload) <= _MAX_MANIFEST:
        raise PhysicalArchiveError("invalid manifest size")
    if not isinstance(manifest_remote, str) or "\\x00" in manifest_remote:
        raise PhysicalArchiveError("invalid remote")
    try:
        data = json.loads(payload, object_pairs_hook=_pairs, parse_constant=_reject_constant)
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise PhysicalArchiveError("malformed manifest") from exc
    if not isinstance(data, dict):
        raise PhysicalArchiveError("manifest must be object")
    fmt = data.get("format")
    if fmt not in ("sqlite-physical-v1", "sqlite-physical-v2"):
        raise PhysicalArchiveError("unsupported archive format")
    expected_keys = {"format", "database", "records", "files", "source_quick_check", "captured_at"}
    if fmt == "sqlite-physical-v2":
        expected_keys |= {"compression", "level"}
        if data.get("compression") != "zstd" or data.get("level") != 3:
            raise PhysicalArchiveError("unexpected zstd metadata")
    if set(data) != expected_keys:
        raise PhysicalArchiveError("unexpected manifest keys")
    db = data["database"]
    match = _DB.fullmatch(db) if isinstance(db, str) else None
    if not match:
        raise PhysicalArchiveError("unexpected database filename")
    try:
        session = date(int(match[1]), int(match[2]), int(match[3])).isoformat()
        datetime.fromisoformat(data["captured_at"])
    except (ValueError, TypeError) as exc:
        raise PhysicalArchiveError("invalid session/capture timestamp") from exc
    if data["source_quick_check"] != "ok" or not _positive(data["records"]):
        raise PhysicalArchiveError("source check or records invalid")
    version = "physical-snapshots-v2" if fmt.endswith("v2") else "physical-snapshots-v1"
    prefix = f"gdrive:{_ROOT}/{version}/{db}/"
    if not manifest_remote.startswith(prefix) or not manifest_remote.endswith("/manifest.json"):
        raise PhysicalArchiveError("manifest outside archive namespace")
    snapshot_id = manifest_remote[len(prefix):-len("/manifest.json")]
    if not _ID.fullmatch(snapshot_id):
        raise PhysicalArchiveError("invalid snapshot identity")
    folder = prefix + snapshot_id + "/"
    files = data["files"]
    if not isinstance(files, dict) or db not in files or not 1 <= len(files) <= 2:
        raise PhysicalArchiveError("database component missing")
    if set(files) - {db, db + "-wal"}:
        raise PhysicalArchiveError("unexpected SQLite component")
    ext = ".zst" if fmt.endswith("v2") else ".gz"
    parts = []
    for name, meta in sorted(files.items()):
        if not isinstance(meta, dict) or set(meta) != {"bytes", "sha256", "remote"}:
            raise PhysicalArchiveError("invalid component metadata")
        if not _positive(meta["bytes"]) or not isinstance(meta["sha256"], str) or not _SHA.fullmatch(meta["sha256"]):
            raise PhysicalArchiveError("invalid component size/checksum")
        if meta["remote"] != folder + name + ext:
            raise PhysicalArchiveError("component remote mismatch")
        parts.append(PhysicalComponent(name, meta["remote"], meta["bytes"], meta["sha256"]))
    return PhysicalSnapshot(session, fmt, db, data["records"], data["captured_at"], manifest_remote, tuple(parts))
