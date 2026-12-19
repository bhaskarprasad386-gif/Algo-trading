"""Immutable, verified historical replay cache with process-level isolation.

Fetcher is injected and writes only to an isolated staging directory.
No broker sockets, archive deletion, or backup process control is performed.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import os
from pathlib import Path
import re
import shutil
import stat
import tempfile
from typing import Callable, Iterator

from .archive_integrity import (
    ArchiveIntegrityError,
    _open_directory_no_follow,
    parse_manifest,
    verify_parts_fd,
)

_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


class CacheBusy(RuntimeError):
    """Another replay cache worker is publishing a session."""


class CacheDeferred(RuntimeError):
    """Resource/backup guard requested a retry at a safer time."""


@dataclass(frozen=True)
class CacheEntry:
    path: Path
    session: str
    part_count: int
    total_bytes: int
    cache_hit: bool


class VerifiedCacheSession:
    """Read-only, descriptor-pinned access to one verified cache session."""

    def __init__(self, root_fd: int, manifest: object):
        self._root_fd = root_fd
        self.manifest = manifest
        self._closed = False

    def close(self) -> None:
        if not self._closed:
            os.close(self._root_fd)
            self._closed = True

    def _open_part(self, name: str, max_bytes: int):
        if self._closed:
            raise ValueError("verified session handle is closed")
        if type(max_bytes) is not int or max_bytes < 0:
            raise ValueError("max_bytes must be a non-negative integer")
        part = next((item for item in self.manifest.parts if item.name == name), None)
        if part is None:
            raise ArchiveIntegrityError("file is not listed in verified manifest")
        if part.bytes > max_bytes:
            raise ArchiveIntegrityError("file exceeds caller limit (caller byte limit)")
        try:
            fd = os.open(
                part.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=self._root_fd,
            )
        except OSError as exc:
            raise ArchiveIntegrityError(f"cannot safely open {part.name}") from exc
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or before.st_size != part.bytes:
            os.close(fd)
            raise ArchiveIntegrityError(f"invalid file size/type: {part.name}")
        return part, fd, before

    @staticmethod
    def _finish_part(part: object, fd: int, before: os.stat_result, digest: object,
                     count: int) -> None:
        after = os.fstat(fd)
        identity_before = (before.st_dev, before.st_ino, before.st_size,
                           before.st_mtime_ns, before.st_ctime_ns)
        identity_after = (after.st_dev, after.st_ino, after.st_size,
                          after.st_mtime_ns, after.st_ctime_ns)
        if count != part.bytes or identity_before != identity_after:
            raise ArchiveIntegrityError(f"part changed during hand-off: {part.name}")
        if digest.hexdigest() != part.sha256:
            raise ArchiveIntegrityError(f"checksum mismatch: {part.name}")

    def read_part(self, name: str, *, max_bytes: int) -> bytes:
        """Read one listed part, enforcing a caller cap and fresh SHA-256 check."""
        part, fd, before = self._open_part(name, max_bytes)
        try:
            payload = bytearray()
            digest = hashlib.sha256()
            while len(payload) < part.bytes:
                block = os.read(fd, min(1024 * 1024, part.bytes - len(payload)))
                if not block:
                    raise ArchiveIntegrityError(f"truncated part: {part.name}")
                payload.extend(block)
                digest.update(block)
            self._finish_part(part, fd, before, digest, len(payload))
            return bytes(payload)
        finally:
            os.close(fd)

    def stream_part_to(self, name: str, *, destination: object, max_bytes: int,
                       chunk_bytes: int = 1024 * 1024) -> int:
        """Stream verified opaque bytes from the pinned directory in bounded chunks."""
        if type(chunk_bytes) is not int or chunk_bytes < 1:
            raise ValueError("chunk_bytes must be positive")
        writer = getattr(destination, "write", None)
        if not callable(writer):
            raise TypeError("destination must provide write(bytes)")
        part, fd, before = self._open_part(name, max_bytes)
        try:
            digest = hashlib.sha256()
            count = 0
            while count < part.bytes:
                chunk = os.read(fd, min(chunk_bytes, part.bytes - count))
                if not chunk:
                    raise ArchiveIntegrityError(f"truncated part: {part.name}")
                result = writer(chunk)
                if result != len(chunk):
                    raise OSError("destination performed a short binary write")
                count += len(chunk)
                digest.update(chunk)
            self._finish_part(part, fd, before, digest, count)
            return count
        finally:
            os.close(fd)

    def resume_part_to(self, name: str, *, destination: object, max_bytes: int,
                       chunk_bytes: int = 1024 * 1024) -> int:
        """Resume only when the existing destination is an exact source prefix."""
        required = ("read", "write", "seek", "tell")
        if any(not callable(getattr(destination, attr, None)) for attr in required):
            raise TypeError("destination must be a seekable binary read/write file")
        if type(chunk_bytes) is not int or chunk_bytes < 1:
            raise ValueError("chunk_bytes must be positive")
        part, fd, before = self._open_part(name, max_bytes)
        try:
            destination.seek(0, os.SEEK_END)
            existing = destination.tell()
            if type(existing) is not int or existing < 0 or existing > part.bytes:
                raise ValueError("partial destination length is outside verified file size")
            digest = hashlib.sha256()
            copied = 0
            destination.seek(0)
            while copied < existing:
                amount = min(chunk_bytes, existing - copied)
                source_chunk = os.read(fd, amount)
                target_chunk = destination.read(amount)
                if (len(source_chunk) != amount or
                    not isinstance(target_chunk, (bytes, bytearray)) or
                    bytes(target_chunk) != source_chunk):
                    raise ValueError("partial destination does not match verified source prefix")
                digest.update(source_chunk)
                copied += amount
            destination.seek(existing)
            while copied < part.bytes:
                chunk = os.read(fd, min(chunk_bytes, part.bytes - copied))
                if not chunk:
                    raise ArchiveIntegrityError(f"truncated part: {part.name}")
                result = destination.write(chunk)
                if result != len(chunk):
                    raise OSError("destination performed a short binary write")
                digest.update(chunk)
                copied += len(chunk)
            flush = getattr(destination, "flush", None)
            if callable(flush):
                flush()
            self._finish_part(part, fd, before, digest, copied)
            destination.seek(0, os.SEEK_END)
            if destination.tell() != part.bytes:
                raise ValueError("destination size does not match verified source")
            return copied
        finally:
            os.close(fd)



class VerifiedReplayCache:
    """Publish a fully verified session via an atomic directory rename.

    The cache directory must be owned by the replay service account.
    Do not point it at the live data or backup archive directory.
    """

    def __init__(self, root: str | Path, *, min_free_bytes: int = 1 << 30):
        self.root = Path(root)
        if type(min_free_bytes) is not int or min_free_bytes < 0:
            raise ValueError("min_free_bytes must be non-negative")
        self.min_free_bytes = min_free_bytes

    @staticmethod
    def _key(key: str) -> str:
        if not isinstance(key, str) or not _KEY.fullmatch(key) or key in {".", ".."}:
            raise ValueError("invalid cache key")
        return key

    def _guard(self, guard: Callable[[], bool] | None) -> None:
        if guard is not None and not guard():
            raise CacheDeferred("replay guard declined work")

    @staticmethod
    def _read_manifest_at(root_fd: int) -> bytes:
        """Read manifest relative to the already-open session directory."""
        try:
            fd = os.open(
                "manifest.json",
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=root_fd,
            )
        except OSError as exc:
            raise ArchiveIntegrityError("cannot safely open cache manifest") from exc
        try:
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode):
                raise ArchiveIntegrityError("cache manifest is not a regular file")
            if before.st_size > 1024 * 1024:
                raise ArchiveIntegrityError("cache manifest too large")
            payload = bytearray()
            while len(payload) <= 1024 * 1024:
                block = os.read(fd, min(64 * 1024, 1024 * 1024 + 1 - len(payload)))
                if not block:
                    break
                payload.extend(block)
            after = os.fstat(fd)
            identity_before = (before.st_dev, before.st_ino, before.st_size,
                               before.st_mtime_ns, before.st_ctime_ns)
            identity_after = (after.st_dev, after.st_ino, after.st_size,
                              after.st_mtime_ns, after.st_ctime_ns)
            if len(payload) != before.st_size or identity_before != identity_after:
                raise ArchiveIntegrityError("cache manifest changed during read")
            return bytes(payload)
        finally:
            os.close(fd)

    def _verify_fd(self, folder: Path, root_fd: int, expected_session: str, *,
                   cache_hit: bool) -> tuple[CacheEntry, object]:
        """Verify all cache metadata and parts through a caller-owned directory fd."""
        root_before = os.fstat(root_fd)
        if not stat.S_ISDIR(root_before.st_mode):
            raise ArchiveIntegrityError("cache entry is not a real directory")
        manifest = parse_manifest(self._read_manifest_at(root_fd))
        if manifest.session != expected_session:
            raise ArchiveIntegrityError("wrong session in cache entry")
        expected = {"manifest.json", *(part.name for part in manifest.parts)}
        try:
            actual_names = set(os.listdir(root_fd))
        except OSError as exc:
            raise ArchiveIntegrityError("cannot inspect cache entry") from exc
        if actual_names != expected:
            unexpected = sorted(actual_names - expected)
            missing = sorted(expected - actual_names)
            raise ArchiveIntegrityError(
                f"cache directory inventory mismatch: unexpected={unexpected}, missing={missing}"
            )
        for name in actual_names:
            try:
                item_stat = os.stat(name, dir_fd=root_fd, follow_symlinks=False)
            except OSError as exc:
                raise ArchiveIntegrityError(f"cannot inspect cache entry: {name}") from exc
            if not stat.S_ISREG(item_stat.st_mode):
                raise ArchiveIntegrityError(f"cache entry is not a regular file: {name}")
        verify_parts_fd(root_fd, manifest, expected_session=expected_session)
        root_after = os.fstat(root_fd)
        try:
            path_after = os.stat(folder, follow_symlinks=False)
        except OSError as exc:
            raise ArchiveIntegrityError("cache directory path changed during verification") from exc
        if (
            (root_before.st_dev, root_before.st_ino)
            != (root_after.st_dev, root_after.st_ino)
            or (root_after.st_dev, root_after.st_ino)
            != (path_after.st_dev, path_after.st_ino)
            or not stat.S_ISDIR(path_after.st_mode)
        ):
            raise ArchiveIntegrityError("cache directory identity changed during verification")
        return (CacheEntry(folder, manifest.session, len(manifest.parts),
                           manifest.total_bytes, cache_hit), manifest)

    def _verify(self, folder: Path, expected_session: str, *, cache_hit: bool) -> CacheEntry:
        """Verify manifest, inventory and parts through one directory fd."""
        try:
            root_fd = _open_directory_no_follow(folder)
        except (OSError, ArchiveIntegrityError) as exc:
            raise ArchiveIntegrityError("cache entry is not a real directory") from exc
        try:
            entry, _manifest = self._verify_fd(
                folder, root_fd, expected_session, cache_hit=cache_hit
            )
            return entry
        finally:
            os.close(root_fd)

    @contextmanager
    def open_verified_session(self, key: str, session: str, *, folder: str | Path | None = None) -> Iterator["VerifiedCacheSession"]:
        """Yield a descriptor-pinned verified session while retaining the cache lock.

        The yielded handle reads only manifest-listed files relative to its open
        directory descriptor. Each read is bounded and re-hashes the bytes before
        returning them. Keep all downstream reads inside this context.
        """
        key = self._key(key)
        if not isinstance(session, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", session):
            raise ValueError("invalid session date")
        with self._lock():
            folder = Path(folder) if folder is not None else self.root / key
            try:
                root_fd = _open_directory_no_follow(folder)
            except (OSError, ArchiveIntegrityError) as exc:
                raise ArchiveIntegrityError("cache entry is not a real directory") from exc
            handle = None
            try:
                _entry, manifest = self._verify_fd(
                    folder, root_fd, session, cache_hit=True
                )
                handle = VerifiedCacheSession(root_fd, manifest)
                root_fd = -1
                yield handle
            finally:
                if handle is not None:
                    handle.close()
                if root_fd >= 0:
                    os.close(root_fd)

    @contextmanager
    def locked(self) -> Iterator[None]:
        """Hold the exclusive cache lock while inspecting published entries.

        Callers that hand cache files to another component must keep this lock
        for the complete verification/inventory operation so a concurrent
        publisher cannot replace the directory during that operation.
        """
        with self._lock():
            yield

    @contextmanager
    def _lock(self) -> Iterator[None]:
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.root.is_symlink():
            raise ArchiveIntegrityError("cache root cannot be a symlink")
        if not hasattr(os, "O_NOFOLLOW"):
            raise ArchiveIntegrityError("platform cannot safely open the cache lock")
        lock_path = self.root / ".replay.lock"
        try:
            lock_fd = os.open(
                lock_path,
                os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0),
                0o600,
            )
        except OSError as exc:
            raise ArchiveIntegrityError("cache lock file cannot be opened safely") from exc
        try:
            if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
                raise ArchiveIntegrityError("cache lock is not a regular file")
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise CacheBusy("another replay cache worker holds the lock") from exc
            try:
                yield
            finally:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)

    def resolve(self, key: str, session: str,
                fetch: Callable[[Path], None], *,
                guard: Callable[[], bool] | None = None,
                expected_bytes: int | None = None) -> CacheEntry:
        """Return verified cache entry or fetch into isolated staging.

        fetch(staging_dir) must create manifest.json and the named parts.
        It must never write outside staging_dir. Callers must trust the fetch
        implementation and enforce their own remote read-only permissions.
        """
        key = self._key(key)
        if not callable(fetch):
            raise TypeError("fetch must be callable")
        if expected_bytes is not None and (type(expected_bytes) is not int or expected_bytes < 0):
            raise ValueError("expected_bytes must be non-negative")
        with self._lock():
            self._guard(guard)
            target = self.root / key
            if target.exists() or target.is_symlink():
                return self._verify(target, session, cache_hit=True)
            if expected_bytes is not None:
                free = shutil.disk_usage(self.root).free
                if free < expected_bytes + self.min_free_bytes:
                    raise CacheDeferred("insufficient free space for replay cache")
            with tempfile.TemporaryDirectory(prefix=".replay-staging-", dir=self.root) as temp:
                stage = Path(temp)
                self._guard(guard)
                fetch(stage)
                self._guard(guard)
                entry = self._verify(stage, session, cache_hit=False)
                free = shutil.disk_usage(self.root).free
                if free < self.min_free_bytes:
                    raise CacheDeferred("disk reserve breached")
                # Ensure data and directory metadata are durable before publication.
                for part in stage.iterdir():
                    if not part.is_file() or part.is_symlink():
                        raise ArchiveIntegrityError("unexpected cache entry")
                    with part.open("rb") as stream:
                        os.fsync(stream.fileno())
                fd = os.open(stage, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
                stage.rename(target)
                root_fd = os.open(self.root, os.O_RDONLY)
                try:
                    os.fsync(root_fd)
                finally:
                    os.close(root_fd)
                return CacheEntry(target, entry.session, entry.part_count,
                                  entry.total_bytes, False)
