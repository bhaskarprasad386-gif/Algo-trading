"""Crash-safe append-only spool for Shared Index callback observations.

This is the durable ingress primitive for the decoupled live-state and
SQLite-recorder pipeline. An append is acknowledged only after fsync.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
from threading import RLock
from typing import Any, Iterator, Mapping


class SpoolCorruptionError(RuntimeError):
    """Raised when a complete spool frame fails integrity validation."""


class SpoolFullError(OSError):
    """Configured spool capacity is exhausted; callback admission fails closed."""


class SharedIndexDurableSpool:
    """Single-owner append log with torn-tail recovery and a cross-process lease.

    Frames are newline-delimited canonical JSON. Each frame carries a SHA-256
    checksum over its version and payload. A partial final frame is treated as
    an interrupted append and truncated; corruption in a complete frame fails
    closed rather than silently skipping data.
    """

    VERSION = 1
    MAX_FRAME_BYTES = 1024 * 1024

    def __init__(self, path: str | os.PathLike[str], *, max_bytes: int = 1024 * 1024 * 1024) -> None:
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        self.max_bytes = max_bytes
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._closed = False
        self._failed_error: str | None = None
        self._fd: int | None = None
        # A stable sidecar lease prevents another process retaining an old fd across compaction.
        self._owner_fd = os.open(str(self.path) + ".owner.lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(self._owner_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(self._owner_fd)
            raise RuntimeError("durable spool already has an active process owner") from exc
        try:
            self._fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_APPEND, 0o600)
            # Persist the directory entry as well as subsequent frame contents.
            directory_fd = os.open(self.path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            self._recover_tail()
        except Exception:
            if self._fd is not None:
                os.close(self._fd)
            fcntl.flock(self._owner_fd, fcntl.LOCK_UN)
            os.close(self._owner_fd)
            self._closed = True
            raise

    @staticmethod
    def _canonical(value: Any) -> bytes:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")

    @classmethod
    def _frame(cls, payload: Mapping[str, Any]) -> bytes:
        body = {"version": cls.VERSION, "payload": dict(payload)}
        digest = hashlib.sha256(cls._canonical(body)).hexdigest()
        frame = cls._canonical({"body": body, "sha256": digest}) + b"\n"
        if len(frame) > cls.MAX_FRAME_BYTES:
            raise ValueError("spool frame exceeds 1 MiB limit")
        return frame

    @classmethod
    def _decode_frame(cls, raw: bytes) -> dict[str, Any]:
        # raw excludes the newline; enforce the same limit as the writer even
        # when a complete oversized frame arrives in a single read chunk.
        if len(raw) + 1 > cls.MAX_FRAME_BYTES:
            raise SpoolCorruptionError("spool frame exceeds 1 MiB limit")
        try:
            envelope = json.loads(raw.decode("utf-8"))
            if not isinstance(envelope, dict) or set(envelope) != {"body", "sha256"}:
                raise SpoolCorruptionError("invalid spool frame envelope schema")
            body = envelope["body"]
            checksum = envelope["sha256"]
            if not isinstance(body, dict) or set(body) != {"version", "payload"}:
                raise SpoolCorruptionError("invalid spool frame body schema")
            version = body["version"]
            if isinstance(version, bool) or not isinstance(version, int) or version != cls.VERSION:
                raise SpoolCorruptionError("unsupported spool frame version")
            expected = hashlib.sha256(cls._canonical(body)).hexdigest()
            if not isinstance(checksum, str) or checksum != expected:
                raise SpoolCorruptionError("spool frame checksum mismatch")
            payload = body["payload"]
            if not isinstance(payload, dict):
                raise SpoolCorruptionError("spool frame payload must be an object")
            return payload
        except SpoolCorruptionError:
            raise
        except Exception as exc:
            raise SpoolCorruptionError("invalid complete spool frame") from exc

    def _recover_tail(self) -> None:
        """Validate complete frames incrementally and truncate only a torn tail."""
        with self._lock:
            fcntl.flock(self._fd, fcntl.LOCK_EX)
            try:
                size = os.fstat(self._fd).st_size
                offset = 0
                valid_end = 0
                pending = bytearray()
                while offset < size:
                    chunk = os.pread(self._fd, min(64 * 1024, size - offset), offset)
                    if not chunk:
                        raise SpoolCorruptionError("spool shortened during recovery")
                    offset += len(chunk)
                    pending.extend(chunk)
                    while True:
                        boundary = pending.find(b"\n")
                        if boundary < 0:
                            break
                        raw = bytes(pending[:boundary])
                        del pending[:boundary + 1]
                        self._decode_frame(raw)
                        valid_end = offset - len(pending)
                    if len(pending) > self.MAX_FRAME_BYTES:
                        raise SpoolCorruptionError("spool frame exceeds 1 MiB limit")
                if valid_end != size:
                    os.ftruncate(self._fd, valid_end)
                    os.fsync(self._fd)
            finally:
                fcntl.flock(self._fd, fcntl.LOCK_UN)

    def append_many(self, payloads: list[Mapping[str, Any]]) -> tuple[int, ...]:
        """Append a group of frames with one fsync and all-or-nothing acknowledgement.

        Frames are fully encoded before taking the file lock. If any write or
        fsync fails, the entire unacknowledged group is truncated and fsynced
        before the spool can accept another group.
        """
        if not payloads:
            return ()
        frames = tuple(self._frame(payload) for payload in payloads)
        batch = b"".join(frames)
        with self._lock:
            if self._closed:
                raise RuntimeError("durable spool is closed")
            if self._failed_error is not None:
                raise RuntimeError(f"durable spool is fenced: {self._failed_error}")
            fcntl.flock(self._fd, fcntl.LOCK_EX)
            try:
                offset = os.lseek(self._fd, 0, os.SEEK_END)
                if offset + len(batch) > self.max_bytes:
                    raise SpoolFullError("durable spool capacity exhausted; callback admission rejected")
                try:
                    view = memoryview(batch)
                    while view:
                        written = os.write(self._fd, view)
                        if written <= 0:
                            raise OSError("spool append made no forward progress")
                        view = view[written:]
                    os.fsync(self._fd)
                except Exception:
                    try:
                        os.ftruncate(self._fd, offset)
                        os.fsync(self._fd)
                    except Exception as rollback_error:
                        self._failed_error = (
                            f"append rollback could not be made durable: "
                            f"{type(rollback_error).__name__}: {rollback_error}"
                        )[:300]
                        raise OSError(
                            "spool append failed and rollback was not durable; spool fenced"
                        ) from rollback_error
                    raise
                offsets = []
                cursor = offset
                for frame in frames:
                    offsets.append(cursor)
                    cursor += len(frame)
                return tuple(offsets)
            finally:
                fcntl.flock(self._fd, fcntl.LOCK_UN)

    def append(self, payload: Mapping[str, Any]) -> int:
        """Append one payload with the same crash-safe group-commit primitive."""
        return self.append_many([payload])[0]

    def replay(self, *, after_offset: int = 0) -> Iterator[tuple[int, dict[str, Any]]]:
        """Stream verified frames in append order without retaining the full log."""
        if isinstance(after_offset, bool) or not isinstance(after_offset, int) or after_offset < 0:
            raise ValueError("after_offset must be a non-negative integer")
        with self._lock:
            if self._closed:
                raise RuntimeError("durable spool is closed")
            fcntl.flock(self._fd, fcntl.LOCK_SH)
            try:
                snapshot_size = os.fstat(self._fd).st_size
                if after_offset > snapshot_size:
                    raise ValueError("after_offset exceeds spool size")
                read_fd = os.dup(self._fd)
            finally:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
        try:
            # The spool is newline-delimited canonical JSON: literal newlines
            # within string values are escaped. The preceding delimiter is a
            # sufficient boundary check after full startup integrity validation.
            # Do not repeatedly read the already checkpointed prefix; doing so
            # on every bounded recorder page is quadratic in backlog size.
            if after_offset and os.pread(read_fd, 1, after_offset - 1) != b"\n":
                if after_offset == snapshot_size:
                    raise SpoolCorruptionError("unterminated spool tail; reopen to recover")
                raise ValueError("after_offset must point to a frame boundary")
            offset = after_offset
            pending = bytearray()
            while offset < snapshot_size:
                chunk = os.pread(read_fd, min(64 * 1024, snapshot_size - offset), offset)
                if not chunk:
                    raise SpoolCorruptionError("spool shortened during replay")
                offset += len(chunk)
                pending.extend(chunk)
                while True:
                    boundary = pending.find(b"\n")
                    if boundary < 0:
                        break
                    frame_start = offset - len(pending)
                    raw = bytes(pending[:boundary])
                    del pending[:boundary + 1]
                    yield frame_start, self._decode_frame(raw)
                if len(pending) > self.MAX_FRAME_BYTES:
                    raise SpoolCorruptionError("spool frame exceeds 1 MiB limit")
            if pending:
                raise SpoolCorruptionError("unterminated spool tail; reopen to recover")
        finally:
            os.close(read_fd)

    def compact_prefix(self, before_offset: int) -> int:
        """Atomically discard a committed prefix while preserving concurrent tail appends.

        The caller must persist checkpoint offset zero before invoking this method.
        If the process dies before replacement, replaying the old prefix is safe
        because each frame carries its original stable receive identity.
        """
        if isinstance(before_offset, bool) or not isinstance(before_offset, int) or before_offset < 0:
            raise ValueError("before_offset must be a non-negative integer")
        if before_offset == 0:
            return 0
        # Validate that the checkpoint is a frame boundary before rewriting.
        iterator = self.replay(after_offset=before_offset)
        try:
            next(iterator, None)
        finally:
            iterator.close()
        with self._lock:
            if self._closed:
                raise RuntimeError("durable spool is closed")
            old_fd = self._fd
            fcntl.flock(old_fd, fcntl.LOCK_EX)
            temporary = self.path.with_name(self.path.name + f".{os.getpid()}.compact")
            replacement_published = False
            try:
                size = os.fstat(old_fd).st_size
                if before_offset > size:
                    raise ValueError("before_offset exceeds spool size")
                target_fd = os.open(temporary, os.O_CREAT | os.O_TRUNC | os.O_RDWR | os.O_APPEND, 0o600)
                try:
                    offset = before_offset
                    while offset < size:
                        chunk = os.pread(old_fd, min(64 * 1024, size - offset), offset)
                        if not chunk:
                            raise SpoolCorruptionError("spool shortened during compaction")
                        view = memoryview(chunk)
                        while view:
                            written = os.write(target_fd, view)
                            if written <= 0:
                                raise OSError("spool compaction made no forward progress")
                            view = view[written:]
                        offset += len(chunk)
                    os.fsync(target_fd)
                    os.replace(temporary, self.path)
                    self._fd = target_fd
                    target_fd = -1
                    replacement_published = True
                    fcntl.flock(old_fd, fcntl.LOCK_UN)
                    os.close(old_fd)
                    directory_fd = os.open(
                        self.path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                    )
                    try:
                        os.fsync(directory_fd)
                    finally:
                        os.close(directory_fd)
                    return before_offset
                finally:
                    if target_fd >= 0:
                        os.close(target_fd)
            except Exception as exc:
                if replacement_published:
                    # The new inode is already visible at the canonical path.
                    # If the directory entry cannot be fsynced, its crash
                    # durability is unknown: preserve the current fd for safe
                    # reads/close, but fence all future appends until recovery.
                    self._failed_error = (
                        "compaction replacement published but directory durability "
                        f"is unknown: {type(exc).__name__}: {exc}"
                    )[:300]
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass
                raise
            finally:
                # After successful replacement the old descriptor is already
                # unlocked/closed; otherwise release its process-shared lock.
                if self._fd == old_fd:
                    fcntl.flock(old_fd, fcntl.LOCK_UN)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            if self._closed:
                return {"enabled": False, "closed": True, "bytes": 0}
            return {
                "enabled": True,
                "closed": False,
                "path": str(self.path),
                "bytes": os.fstat(self._fd).st_size,
                "durability": "fsync_per_append_batch",
                "integrity": "sha256_per_frame",
                "max_bytes": self.max_bytes,
                "capacity_exhausted": os.fstat(self._fd).st_size >= self.max_bytes,
                "failed": self._failed_error is not None,
                "error": self._failed_error,
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            try:
                os.fsync(self._fd)
            finally:
                os.close(self._fd)
                fcntl.flock(self._owner_fd, fcntl.LOCK_UN)
                os.close(self._owner_fd)
                self._closed = True

    def __enter__(self) -> "SharedIndexDurableSpool":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()
