"""Qualification-only append log with immutable sealed segments.

Offsets are logical and never rebased. The recorder must persist its SQLite
commit checkpoint before asking us to retire a prefix. A separate fsynced
floor protects against interrupted multi-file unlink; retired files are never
replayed. Segment creation is durable before any append ACK. No migration
from/to a legacy spool is implicit.
"""
from __future__ import annotations

import fcntl
import json
import os
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from time import monotonic_ns
from typing import Any, Iterator, Mapping

from .shared_index_durable_spool import (
    SharedIndexDurableSpool, SpoolCorruptionError, SpoolFullError,
    FSYNC_STALL_THRESHOLDS_MS, _record_fsync_stalls, _CanonicalFrameProofs,
)


@dataclass
class _Segment:
    start: int
    fd: int
    size: int

    @property
    def end(self) -> int:
        return self.start + self.size


class SharedIndexSegmentedSpool:
    """Single owner, bounded disk/descriptor inventory, pinned durable reads."""

    DEFAULT_SEGMENT_BYTES = 16 * 1024 * 1024
    MAX_SEGMENTS = 1024
    MAX_FRAME_BYTES = SharedIndexDurableSpool.MAX_FRAME_BYTES
    FORMAT = "shared-index-segments-v1"
    # Deliberately not a v1 observation envelope. Pre-segmented executables
    # reject this complete line rather than creating an empty legacy spool.
    LEGACY_FENCE_MARKER = b'{"format":"shared-index-segments-v1"}\n'

    def __init__(self, path, *, max_bytes=1024 * 1024 * 1024,
                 segment_bytes=DEFAULT_SEGMENT_BYTES):
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        if type(segment_bytes) is not int or not 1 <= segment_bytes <= 64 * 1024 * 1024:
            raise ValueError("invalid segment size")
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.directory = Path(str(self.path) + ".segments")
        self.max_bytes = max_bytes
        self.segment_bytes = segment_bytes
        self._append_lock = Lock()
        self._read_lock = Lock()
        self._canonical_proofs = _CanonicalFrameProofs()
        self._maintenance_lock = Lock()
        self._segments: list[_Segment] = []
        self._stored_bytes = 0
        self._stored_segments = 0
        self._pinned_retired_segments = 0
        self._reader_count = 0
        self._pinned_retired_bytes = 0
        self._closed = False
        self._failed_error: str | None = None
        self._metrics = {"segment_rotations": 0, "segment_reclaims": 0,
                         "segments_reclaimed": 0, "reclaimed_bytes": 0,
                          "reclaim_noop_fast_path_count": 0}
        for phase in ("encode", "append_lock_wait", "rollover", "rollover_file_sync", "rollover_dir_sync", "write", "fsync", "reclaim"):
            for measure in ("count", "total_ns", "max_ns"):
                self._metrics[f"{phase}_{measure}"] = 0
        self._metrics.update({f"fsync_over_{ms}ms_count": 0 for ms in FSYNC_STALL_THRESHOLDS_MS})
        self._owner_fd = os.open(str(self.path) + ".owner.lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(self._owner_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(self._owner_fd)
            raise RuntimeError("durable spool already has an active process owner") from exc
        except BaseException:
            os.close(self._owner_fd)
            raise
        try:
            if self.path.is_symlink() or self.directory.is_symlink():
                raise SpoolCorruptionError("spool format resources must not be symlinks")
            if self.path.exists():
                if not self.path.is_file():
                    raise SpoolCorruptionError("legacy spool exists; offline migration required")
                with self.path.open("rb") as marker:
                    content = marker.read(len(self.LEGACY_FENCE_MARKER) + 1)
                if content != self.LEGACY_FENCE_MARKER:
                    raise SpoolCorruptionError("legacy spool exists; offline migration required")
                if not self.directory.is_dir():
                    raise SpoolCorruptionError("segmented spool marker exists without segment directory")
                self._recover()
            else:
                if self.directory.exists():
                    raise SpoolCorruptionError("segment directory exists without durable format marker")
                if Path(str(self.path) + ".checkpoint").exists():
                    raise SpoolCorruptionError("checkpoint exists without segmented spool")
                # Persist the downgrade fence *before* writing any observations.
                with self.path.open("xb") as marker:
                    marker.write(self.LEGACY_FENCE_MARKER)
                    marker.flush()
                    os.fsync(marker.fileno())
                self._sync_directory(self.path.parent)
                self.directory.mkdir(mode=0o700)
                self._sync_directory(self.directory.parent)
                first = self._create_segment(0)
                self._segments.append(first)
                self._stored_segments = 1
                self._write_floor(0)
        except BaseException:
            for seg in self._segments:
                os.close(seg.fd)
            os.close(self._owner_fd)
            self._closed = True
            raise

    @staticmethod
    def _sync_directory(path: Path) -> None:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _segment_path(self, start: int) -> Path:
        return self.directory / f"{start:020d}.log"

    def _create_segment(self, start: int) -> _Segment:
        fd = os.open(self._segment_path(start), os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_APPEND, 0o600)
        try:
            started = monotonic_ns()
            os.fsync(fd)
            with self._read_lock:
                self._observe_locked("rollover_file_sync", started)
            started = monotonic_ns()
            self._sync_directory(self.directory)
            with self._read_lock:
                self._observe_locked("rollover_dir_sync", started)
        except BaseException:
            os.close(fd)
            # An uncertain directory entry must not be reused in-process.
            raise
        return _Segment(start, fd, 0)

    def _write_floor(self, floor: int) -> None:
        temporary = self.directory / "floor.tmp"
        # One maintenance writer under the owner lease. A crash may leave a
        # temp file; only the canonical floor is authoritative on recovery.
        with temporary.open("wb") as handle:
            handle.write(SharedIndexDurableSpool._frame({"format": self.FORMAT, "floor": floor}))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self.directory / "floor")
        self._sync_directory(self.directory)

    def _read_floor(self) -> int:
        with (self.directory / "floor").open("rb") as handle:
            raw = handle.read(self.MAX_FRAME_BYTES + 1)
        if not raw.endswith(b"\n"):
            raise SpoolCorruptionError("invalid segment floor")
        value = SharedIndexDurableSpool._decode_frame(raw[:-1])
        if set(value) != {"format", "floor"} or value["format"] != self.FORMAT or type(value["floor"]) is not int or value["floor"] < 0:
            raise SpoolCorruptionError("invalid segment floor")
        return value["floor"]

    @classmethod
    def _frames(cls, fd: int, start: int, end: int, *, allow_torn_tail=False, proofs=None):
        """Read exact validated physical offsets from a pinned immutable extent."""
        pending = bytearray()
        offset = start
        while offset < end:
            chunk = os.pread(fd, min(64 * 1024, end - offset), offset)
            if not chunk:
                raise SpoolCorruptionError("segment shortened during read")
            offset += len(chunk)
            pending.extend(chunk)
            # A cursor scans each chunk once; compact the consumed prefix
            # only once instead of shifting the remaining bytes per frame.
            base = offset - len(pending)
            consumed = 0
            while True:
                boundary = pending.find(b"\n", consumed)
                if boundary < 0:
                    break
                begin = base + consumed
                raw = bytes(pending[consumed:boundary])
                consumed = boundary + 1
                yield begin, base + consumed, SharedIndexDurableSpool._decode_frame(raw, proofs=proofs)
            if consumed:
                del pending[:consumed]
            if len(pending) > cls.MAX_FRAME_BYTES:
                raise SpoolCorruptionError("spool frame exceeds 1 MiB limit")
        if pending and not allow_torn_tail:
            raise SpoolCorruptionError("torn sealed segment or published extent")

    def _recover(self) -> None:
        floor = self._read_floor()
        starts = []
        retired = []
        for file in self.directory.iterdir():
            if file.name in ("floor", "floor.tmp"):
                continue
            if file.is_symlink() or not file.is_file() or len(file.name) != 24 or not file.name.endswith(".log") or not file.name[:20].isascii() or not file.name[:20].isdigit():
                raise SpoolCorruptionError("unexpected segmented spool entry")
            start = int(file.name[:20])
            (retired if start < floor else starts).append(start)
        starts.sort()
        if not starts or starts[0] != floor or len(starts) + len(retired) > self.MAX_SEGMENTS:
            raise SpoolCorruptionError("segment inventory missing floor or exceeds bound")
        expected = floor
        for i, start in enumerate(starts):
            if start != expected:
                raise SpoolCorruptionError("noncontiguous segment inventory")
            fd = os.open(self._segment_path(start), os.O_RDWR | os.O_APPEND)
            seg = _Segment(start, fd, os.fstat(fd).st_size)
            self._segments.append(seg)
            terminal = i == len(starts) - 1
            valid_end = 0
            for _, valid_end, _ in self._frames(fd, 0, seg.size, allow_torn_tail=terminal):
                pass
            if valid_end != seg.size:
                # Only an interrupted final append can have an incomplete tail.
                os.ftruncate(fd, valid_end)
                os.fsync(fd)
                seg.size = valid_end
            if not terminal and not seg.size:
                raise SpoolCorruptionError("empty sealed segment")
            expected = seg.end
            self._stored_bytes += seg.size
        # A durable floor is the authorization to remove old files after a
        # process crash. Never infer reclamation from file names alone.
        for start in retired:
            self._segment_path(start).unlink()
        if retired:
            self._sync_directory(self.directory)
        self._stored_segments = len(self._segments)
        if self._stored_bytes > self.max_bytes:
            raise SpoolFullError("recovered spool exceeds configured byte capacity")

    @property
    def start_offset(self) -> int:
        with self._read_lock:
            return self._segments[0].start

    def _observe_locked(self, phase, started, *, finished=None):
        elapsed = max(0, (monotonic_ns() if finished is None else finished) - started)
        self._metrics[f"{phase}_count"] += 1
        self._metrics[f"{phase}_total_ns"] += elapsed
        self._metrics[f"{phase}_max_ns"] = max(self._metrics[f"{phase}_max_ns"], elapsed)
        if phase == "fsync":
            _record_fsync_stalls(self._metrics, elapsed)

    def _fail(self, error):
        with self._read_lock:
            self._failed_error = str(error)[:300]

    def _ensure_available_locked(self):
        if self._closed:
            raise RuntimeError("segmented spool is closed")
        if self._failed_error is not None:
            raise SpoolCorruptionError(f"segmented spool fenced: {self._failed_error}")

    def append_many(self, payloads: list[Mapping[str, Any]]) -> tuple[int, ...]:
        if not payloads:
            return ()
        if len(payloads) > 256:
            raise ValueError("segment append group exceeds 256 frames")
        started = monotonic_ns()
        frames = tuple(SharedIndexDurableSpool._frame(p) for p in payloads)
        batch = b"".join(frames)
        with self._read_lock:
            self._observe_locked("encode", started)
        started = monotonic_ns()
        with self._append_lock:
            with self._read_lock:
                self._observe_locked("append_lock_wait", started)
                self._ensure_available_locked()
                active = self._segments[-1]
                if self._stored_bytes + len(batch) > self.max_bytes:
                    raise SpoolFullError("segmented durable spool capacity exhausted")
                rotate = active.size >= self.segment_bytes
                # Count retired pinned extents conservatively via the byte
                # cap; the descriptor inventory itself is also hard bounded.
                if rotate and self._stored_segments >= self.MAX_SEGMENTS:
                    raise SpoolFullError("segmented spool file limit exhausted")
            if rotate:
                started = monotonic_ns()
                try:
                    new = self._create_segment(active.end)
                except BaseException as exc:
                    self._fail(exc)
                    raise
                with self._read_lock:
                    self._segments.append(new)
                    self._stored_segments += 1
                    active = new
                    self._metrics["segment_rotations"] += 1
                    self._observe_locked("rollover", started)
            if os.fstat(active.fd).st_size != active.size:
                self._fail("active segment size changed outside owner")
                raise SpoolCorruptionError("active segment size changed outside owner")
            physical = active.size
            try:
                started = monotonic_ns()
                view = memoryview(batch)
                while view:
                    written = os.write(active.fd, view)
                    if written <= 0:
                        raise OSError("segment append made no forward progress")
                    view = view[written:]
                with self._read_lock:
                    self._observe_locked("write", started)
                started = monotonic_ns()
                try:
                    os.fsync(active.fd)
                finally:
                    # Capture the syscall completion before waiting for the
                    # metrics/read lock. Count attempted physical syncs even
                    # when they raise, consistently with the legacy spool.
                    finished = monotonic_ns()
                    with self._read_lock:
                        self._observe_locked("fsync", started, finished=finished)
            except BaseException:
                try:
                    os.ftruncate(active.fd, physical)
                    os.fsync(active.fd)
                except BaseException as exc:
                    self._fail(f"append rollback not durable: {exc}")
                    raise OSError("segment rollback not durable; spool fenced") from exc
                raise
            self._canonical_proofs.remember_fsynced(frames)
            with self._read_lock:
                # Never expose a partially written or unacknowledged extent.
                active.size += len(batch)
                self._stored_bytes += len(batch)
                self._ensure_available_locked()
            offsets = []
            cursor = active.start + physical
            for frame in frames:
                offsets.append(cursor)
                cursor += len(frame)
            return tuple(offsets)

    def append(self, payload):
        return self.append_many([payload])[0]

    def at_verified_durable_end(self, offset: int) -> bool:
        """Hint for a previously validated logical recorder cursor."""
        with self._read_lock:
            self._ensure_available_locked()
            return offset == self._segments[-1].end

    def replay_with_offsets(self, *, after_offset: int = 0) -> Iterator[tuple[int, int, dict[str, Any]]]:
        if type(after_offset) is not int or after_offset < 0:
            raise ValueError("after_offset must be a non-negative integer")
        pinned = []
        registered = False
        try:
            with self._read_lock:
                self._ensure_available_locked()
                floor, end = self._segments[0].start, self._segments[-1].end
                if not floor <= after_offset <= end:
                    raise ValueError("after_offset outside retained segment range")
                # Each iterator pins at most MAX_SEGMENTS immutable descriptors;
                # recorder has one reader, no external raw spool readers.
                if self._reader_count >= 4:
                    raise RuntimeError("bounded spool replay reader limit reached")
                self._reader_count += 1
                registered = True
                for seg in self._segments:
                    if seg.end > after_offset:
                        pinned.append((seg.start, os.dup(seg.fd), seg.size))
            for start, fd, size in pinned:
                physical = max(0, after_offset - start)
                if physical and os.pread(fd, 1, physical - 1) != b"\n":
                    raise ValueError("after_offset must point to a frame boundary")
                for left, right, payload in self._frames(fd, physical, size, proofs=self._canonical_proofs):
                    yield start + left, start + right, payload
        finally:
            for _, fd, _ in pinned:
                os.close(fd)
            if registered:
                with self._read_lock:
                    self._reader_count -= 1
                    if not self._reader_count:
                        self._stored_bytes -= self._pinned_retired_bytes
                        self._stored_segments -= self._pinned_retired_segments
                        self._pinned_retired_bytes = 0
                        self._pinned_retired_segments = 0

    def replay(self, *, after_offset: int = 0):
        iterator = self.replay_with_offsets(after_offset=after_offset)
        try:
            for start, _, payload in iterator:
                yield start, payload
        finally:
            iterator.close()

    def reclaim_committed_prefix(self, checkpoint: int) -> int:
        """Retire sealed segments covered by a previously durable checkpoint.

        Maintenance I/O (floor fsync + unlink + dir fsync) never holds the
        append lock. Existing readers retain pinned fds; their bytes remain
        charged until all pins are gone. Persisting the floor before unlink
        makes any partially completed deletion restart-safe.
        """
        if type(checkpoint) is not int or checkpoint < 0:
            raise ValueError("invalid committed checkpoint")
        # The common case is a checkpoint inside the first retained segment,
        # or an active-only spool. Do not acquire the maintenance mutex or
        # copy the segment inventory just to discover there is nothing to do.
        # This is a point-in-time observation, not a cached watermark: a
        # rollover can make the same checkpoint eligible on the next call.
        with self._read_lock:
            self._ensure_available_locked()
            if not self._segments[0].start <= checkpoint <= self._segments[-1].end:
                raise ValueError("checkpoint outside retained spool range")
            if len(self._segments) == 1 or self._segments[0].end > checkpoint:
                self._metrics["reclaim_noop_fast_path_count"] += 1
                return 0
        # Never hold the read lock while acquiring the maintenance mutex.
        # Revalidate under the original lock order before making any changes.
        with self._maintenance_lock:
            with self._read_lock:
                self._ensure_available_locked()
                if not self._segments[0].start <= checkpoint <= self._segments[-1].end:
                    raise ValueError("checkpoint outside retained spool range")
                retired = []
                for index, seg in enumerate(self._segments):
                    if index == len(self._segments) - 1 or seg.end > checkpoint:
                        break
                    retired.append(seg)
                if not retired:
                    return 0
                floor = retired[-1].end
                size = sum(seg.size for seg in retired)
            started = monotonic_ns()
            try:
                self._write_floor(floor)
                with self._read_lock:
                    self._segments = self._segments[len(retired):]
                for seg in retired:
                    os.close(seg.fd)
                for seg in retired:
                    self._segment_path(seg.start).unlink()
                self._sync_directory(self.directory)
            except BaseException as exc:
                self._fail(f"segment reclamation failed: {exc}")
                raise
            with self._read_lock:
                if self._reader_count:
                    self._pinned_retired_bytes += size
                    self._pinned_retired_segments += len(retired)
                else:
                    self._stored_bytes -= size
                    self._stored_segments -= len(retired)
                self._metrics["segment_reclaims"] += 1
                self._metrics["segments_reclaimed"] += len(retired)
                self._metrics["reclaimed_bytes"] += size
                self._observe_locked("reclaim", started)
            return size

    def snapshot(self):
        with self._read_lock:
            if self._closed:
                return {"enabled": False, "closed": True, "bytes": 0}
            return {"enabled": True, "closed": False, "path": str(self.path),
                    "bytes": self._stored_bytes, "start_offset": self._segments[0].start,
                    "logical_end_offset": self._segments[-1].end,
                    "published_durable_bytes": self._segments[-1].end - self._segments[0].start,
                    "replay_isolation": "PINNED_IMMUTABLE_SEGMENTS",
                    "durability": "fsync_per_append_batch", "integrity": "sha256_per_frame",
                    "max_bytes": self.max_bytes, "capacity_exhausted": self._stored_bytes >= self.max_bytes,
                    "segment_target_bytes": self.segment_bytes, "segments": len(self._segments),
                    "stored_segments": self._stored_segments,
                    "pinned_retired_bytes": self._pinned_retired_bytes, "failed": self._failed_error is not None,
                    "error": self._failed_error, **self._metrics}

    def try_snapshot(self):
        # No filesystem operations and no append/maintenance lock acquisition.
        return self.snapshot()

    def close(self):
        with self._maintenance_lock, self._append_lock, self._read_lock:
            if self._closed:
                return
            if self._reader_count:
                # Keep the lease until all pinned extents are released so a
                # new owner cannot inherit unaccounted physical disk bytes.
                raise RuntimeError("close requires all segmented spool readers to retire")
            try:
                os.fsync(self._segments[-1].fd)
            finally:
                for seg in self._segments:
                    os.close(seg.fd)
                os.close(self._owner_fd)
                self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
