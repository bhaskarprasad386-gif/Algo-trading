"""Fail-closed integrity checks for historical replay archive parts.

This module has no broker, network or production database dependencies.
Only verified immutable files should be handed to a replay data source.
"""
from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Callable, Mapping

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}\Z")


class ArchiveIntegrityError(ValueError):
    """Archive cannot be trusted for historical replay."""


@dataclass(frozen=True)
class ArchivePart:
    name: str
    bytes: int
    sha256: str


@dataclass(frozen=True)
class VerifiedArchive:
    session: str
    parts: tuple[ArchivePart, ...]
    total_bytes: int


def _integer(value: object, name: str, *, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise ArchiveIntegrityError(f"invalid {name}")
    return value


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """Reject duplicate JSON keys instead of silently keeping the last value."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ArchiveIntegrityError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> None:
    raise ArchiveIntegrityError(f"non-standard JSON constant: {value}")


def parse_manifest(data: bytes, *, max_parts: int = 4096,
                   max_part_bytes: int = 512 * 1024 * 1024) -> VerifiedArchive:
    """Validate strict manifest schema, identities and declared resource limits."""
    if not isinstance(data, bytes) or len(data) > 1024 * 1024:
        raise ArchiveIntegrityError("manifest too large or invalid")
    if type(max_parts) is not int or max_parts < 1:
        raise ArchiveIntegrityError("invalid max_parts")
    if type(max_part_bytes) is not int or max_part_bytes < 1:
        raise ArchiveIntegrityError("invalid max_part_bytes")
    try:
        raw = json.loads(
            data,
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant,
        )
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise ArchiveIntegrityError("invalid JSON manifest") from exc
    if not isinstance(raw, dict) or set(raw) != {"version", "session", "parts"}:
        raise ArchiveIntegrityError("invalid manifest schema")
    if type(raw.get("version")) is not int or raw["version"] != 1:
        raise ArchiveIntegrityError("unsupported manifest")
    session = raw.get("session")
    if not isinstance(session, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", session):
        raise ArchiveIntegrityError("invalid session")
    from datetime import date
    try:
        parsed_session = date.fromisoformat(session)
    except ValueError as exc:
        raise ArchiveIntegrityError("invalid calendar date") from exc
    if parsed_session.isoformat() != session:
        raise ArchiveIntegrityError("noncanonical session date")
    parts = raw.get("parts")
    if not isinstance(parts, list) or not 1 <= len(parts) <= max_parts:
        raise ArchiveIntegrityError("invalid part count")
    seen: set[str] = set()
    result: list[ArchivePart] = []
    total = 0
    for item in parts:
        if not isinstance(item, dict) or set(item) != {"name", "bytes", "sha256"}:
            raise ArchiveIntegrityError("invalid part schema")
        name = item.get("name")
        sha = item.get("sha256")
        size = _integer(item.get("bytes"), "part size", minimum=1)
        if (not isinstance(name, str) or not _NAME.fullmatch(name)
                or name in {".", ".."} or name in seen):
            raise ArchiveIntegrityError("invalid or duplicate part name")
        if not isinstance(sha, str) or not _SHA256.fullmatch(sha):
            raise ArchiveIntegrityError("invalid part checksum")
        if size > max_part_bytes:
            raise ArchiveIntegrityError("part exceeds allowed size")
        seen.add(name)
        total += size
        result.append(ArchivePart(name, size, sha))
    return VerifiedArchive(session, tuple(result), total)


def _open_directory_no_follow(path: str | Path) -> int:
    """Open a directory by walking each component without following symlinks.

    Fail closed on platforms that cannot provide the required descriptor-
    relative, no-follow semantics; silently weakening this check is unsafe.
    """
    required = ("O_DIRECTORY", "O_NOFOLLOW")
    if any(not hasattr(os, name) for name in required) or os.open not in os.supports_dir_fd:
        raise ArchiveIntegrityError("platform lacks safe descriptor-relative directory opens")
    absolute = os.path.abspath(os.fspath(path))
    parts = [part for part in absolute.split(os.sep) if part]
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    current: int | None = None
    try:
        current = os.open(os.sep, flags)
        for part in parts:
            next_fd = os.open(part, flags, dir_fd=current)
            os.close(current)
            current = next_fd
        result = current
        current = None
        return result
    except OSError as exc:
        raise ArchiveIntegrityError("archive root contains an unsafe directory component") from exc
    finally:
        if current is not None:
            os.close(current)


def verify_parts_fd(root_fd: int, manifest: VerifiedArchive, *,
                    expected_session: str | None = None,
                    chunk_bytes: int = 1024 * 1024,
                    guard: Callable[[], bool] | None = None) -> None:
    """Verify parts relative to one already-open archive directory descriptor.

    The caller owns root_fd and must keep it open for the complete operation.
    Using one descriptor binds every part lookup to the same directory object,
    even if its pathname is concurrently renamed or replaced.
    """
    if type(chunk_bytes) is not int or chunk_bytes <= 0:
        raise ValueError("chunk_bytes must be positive")
    if guard is not None and not callable(guard):
        raise TypeError("verification guard must be callable")
    if expected_session is not None and (
        not isinstance(expected_session, str)
        or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", expected_session)
        or manifest.session != expected_session
    ):
        raise ArchiveIntegrityError("archive manifest session does not match requested session")
    try:
        root_stat = os.fstat(root_fd)
    except OSError as exc:
        raise ArchiveIntegrityError("archive directory descriptor is invalid") from exc
    import stat
    if not stat.S_ISDIR(root_stat.st_mode):
        raise ArchiveIntegrityError("archive root descriptor is not a directory")
    for part in manifest.parts:
        try:
            fd = os.open(
                part.name,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=root_fd,
            )
        except OSError as exc:
            raise ArchiveIntegrityError(f"cannot safely open {part.name}") from exc
        try:
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_size != part.bytes:
                raise ArchiveIntegrityError(f"invalid file size/type: {part.name}")
            sha = hashlib.sha256()
            remaining = part.bytes
            while remaining:
                if guard is not None and not guard():
                    raise ArchiveIntegrityError("backup guard deferred archive verification")
                block = os.read(fd, min(chunk_bytes, remaining))
                if not block:
                    raise ArchiveIntegrityError(f"truncated part: {part.name}")
                sha.update(block)
                remaining -= len(block)
            after = os.fstat(fd)
            if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns,
                 before.st_ctime_ns) !=
                (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns,
                 after.st_ctime_ns)):
                raise ArchiveIntegrityError(f"part changed during verification: {part.name}")
            if sha.hexdigest() != part.sha256:
                raise ArchiveIntegrityError(f"checksum mismatch: {part.name}")
        finally:
            os.close(fd)


def verify_parts(root: str | Path, manifest: VerifiedArchive,
                 *, expected_session: str | None = None,
                 chunk_bytes: int = 1024 * 1024,
                 guard: Callable[[], bool] | None = None) -> None:
    """Open an archive directory once, then verify all parts through its fd."""
    root_fd = _open_directory_no_follow(root)
    try:
        verify_parts_fd(root_fd, manifest, expected_session=expected_session,
                        chunk_bytes=chunk_bytes, guard=guard)
    finally:
        os.close(root_fd)


def write_manifest_atomic(path: str | Path, manifest: Mapping[str, object]) -> None:
    """Publish manifest only after its data files are durably staged."""
    path = Path(path)
    import tempfile
    payload = json.dumps(manifest, sort_keys=True, separators=(",", ":"),
                         allow_nan=False).encode("utf-8")
    parse_manifest(payload)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_name = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".manifest-",
                                         delete=False) as out:
            tmp_name = out.name
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp_name, path)
        tmp_name = None
        dir_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if tmp_name is not None:
            os.unlink(tmp_name)
