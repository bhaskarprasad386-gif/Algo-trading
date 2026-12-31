"""Crash-safe append-only spool for Shared Index callback observations.

This is the durable ingress primitive for the decoupled live-state and
SQLite-recorder pipeline. An append is acknowledged only after fsync.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import tempfile
from collections import OrderedDict
from pathlib import Path
from threading import Lock, RLock
from time import monotonic_ns, thread_time_ns
from typing import Any, Callable, Iterator, Mapping


# Cumulative exceedance counters for actual append fsync wall time, not the
# enclosing append group (which also contains encoding and lock waits).
# These are diagnostics only: no gate, timeout or acknowledgement is changed.
FSYNC_STALL_THRESHOLDS_MS = (25, 100, 250, 500)


def _record_fsync_stalls(metrics: dict[str, int], elapsed_ns: int) -> None:
    if elapsed_ns > 25_000_000:
        for threshold in FSYNC_STALL_THRESHOLDS_MS:
            if elapsed_ns > threshold * 1_000_000:
                metrics[f"fsync_over_{threshold}ms_count"] += 1


class SpoolCorruptionError(RuntimeError):
    """Raised when a complete spool frame fails integrity validation."""


class SpoolFullError(OSError):
    """Configured spool capacity is exhausted; callback admission fails closed."""


class _CanonicalFrameProofs:
    """Bounded proof cache for canonical frames this owner durably appended.

    A cached digest never replaces the disk-byte checksum. Recovered, foreign,
    or evicted frames always use full on-disk checksum validation.
    """

    LIMIT = 8192
    PREFIX = b'{"body":'
    SUFFIX = b',"sha256":"'

    def __init__(self) -> None:
        self._lock = Lock()
        self._known: OrderedDict[bytes, None] = OrderedDict()

    def remember_fsynced(self, frames: tuple[bytes, ...]) -> None:
        with self._lock:
            for frame in frames:
                digest = frame[-67:-3]
                self._known[digest] = None
                self._known.move_to_end(digest)
            while len(self._known) > self.LIMIT:
                self._known.popitem(last=False)

    def matches(self, raw: bytes, checksum: str) -> bool:
        end = len(raw) - 66 - len(self.SUFFIX)
        if (not raw.startswith(self.PREFIX)
                or not raw.endswith(b'"}')
                or raw[end:end + len(self.SUFFIX)] != self.SUFFIX
                or raw[-66:-2] != checksum.encode("ascii", errors="replace")):
            return False
        with self._lock:
            if raw[-66:-2] not in self._known:
                return False
        return hashlib.sha256(memoryview(raw)[len(self.PREFIX):end]).hexdigest() == checksum


class SharedIndexDurableSpool:
    """Single-owner append log with torn-tail recovery and a cross-process lease.

    New frames are newline-delimited canonical JSON. Each frame carries a SHA-256
    checksum over its version and payload. A partial final frame is treated as
    an interrupted append and truncated; corruption in a complete frame fails
    closed rather than silently skipping data.
    """

    VERSION = 1
    MAX_FRAME_BYTES = 1024 * 1024

    def __init__(self, path: str | os.PathLike[str], *, max_bytes: int = 1024 * 1024 * 1024,
                 _recovery_payload_callback: Callable[[dict[str, Any]], None] | None = None) -> None:
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        self.max_bytes = max_bytes
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._compaction_lock = Lock()
        # Readers pin a published durable extent, not the append/fsync lock.
        # The owner lease prohibits foreign writers; a pinned duplicate fd
        # survives compaction/close without observing an unacknowledged suffix.
        self._read_lock = Lock()
        self._read_fd: int | None = None
        self._durable_end = 0
        self._read_fenced = False
        self._canonical_proofs = _CanonicalFrameProofs()
        # Fixed-size phase counters; no per-frame history or extra disk I/O.
        self._metrics = {
            f"{phase}_{measure}": 0
            for phase in ("encode", "append_lock_wait", "file_lock_wait", "write", "fsync")
            for measure in ("count", "total_ns", "max_ns", "cpu_total_ns", "cpu_max_ns")
        }
        self._metrics.update({f"fsync_over_{ms}ms_count": 0 for ms in FSYNC_STALL_THRESHOLDS_MS})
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
            if Path(str(self.path) + ".segments").exists():
                raise SpoolCorruptionError("segmented spool exists; offline migration required")
            self._fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_APPEND, 0o600)
            # Persist the directory entry as well as subsequent frame contents.
            directory_fd = os.open(self.path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            self._recover_tail(_recovery_payload_callback)
            self._read_fd = self._fd
            self._durable_end = os.fstat(self._fd).st_size
        except Exception:
            if self._fd is not None:
                os.close(self._fd)
            fcntl.flock(self._owner_fd, fcntl.LOCK_UN)
            os.close(self._owner_fd)
            self._closed = True
            raise

    # Keep the former v1 fast-path shape for strictly scoped compatibility
    # with frames written before recursive canonical ordering was restored.
    _FRAME_PAYLOAD_KEYS = ("receive_identity_ns", "received_at_ns", "record")
    _AS_DICT_KEYS = (
        "ask", "ask_qty", "bid", "bid_qty", "close", "exchange",
        "exchange_timestamp_ns", "expiry", "expiry_type", "high",
        "instrument_type", "lot_size", "low", "ltp", "oi", "open",
        "option_type", "payload", "provider_sequence_number",
        "provider_session_id", "received_at_monotonic_ns",
        "received_at_wall_ns", "segment", "strike", "symbol",
        "tick_size", "timeframe", "timestamp_ns", "token",
        "underlying", "volume",
    )

    @staticmethod
    def _canonical(value: Any, *, sort_keys: bool = True) -> bytes:
        return json.dumps(
            value, sort_keys=sort_keys, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")

    @classmethod
    def _frame(cls, payload: Mapping[str, Any]) -> bytes:
        # Top-level key order does not prove recursive canonical order:
        # provider depth arrays can contain mappings at arbitrary levels.
        # Hash exactly one recursively sorted serialization so a durable ACK
        # is always readable by a fresh owner, including after rollback.
        body = {"version": cls.VERSION, "payload": dict(payload)}
        canonical_body = cls._canonical(body)
        digest = hashlib.sha256(canonical_body).hexdigest().encode("ascii")
        # The envelope is byte-identical to canonical JSON (sorted body,
        # sha256 keys); reuse the exact hashed bytes instead of encoding the
        # entire nested payload twice under the GIL for every live tick.
        frame = b'{"body":' + canonical_body + b',"sha256":"' + digest + b'"}\n'
        if len(frame) > cls.MAX_FRAME_BYTES:
            raise ValueError("spool frame exceeds 1 MiB limit")
        return frame

    _ENVELOPE_KEYS = frozenset(("body", "sha256"))
    _BODY_KEYS = frozenset(("version", "payload"))

    @classmethod
    def _matches_legacy_writer(cls, raw: bytes, body: dict[str, Any], checksum: str) -> bool:
        """Authenticate only the exact representation emitted by the old v1 fast path.

        Do not rewrite a frame or synthesize a new digest: checkpoints refer
        to physical bytes. A mismatch must still fail closed unless both the
        old writer's shape and the original complete encoded bytes match.
        This is independent of the process-local fsync proof cache.
        """
        if tuple(body) != ("payload", "version"):
            return False
        payload = body["payload"]
        if type(payload) is not dict or tuple(payload) != cls._FRAME_PAYLOAD_KEYS:
            return False
        record = payload.get("record")
        if type(record) is not dict or tuple(record) != cls._AS_DICT_KEYS:
            return False
        inner = record.get("payload")
        if inner and not (
            type(inner) is dict
            and (len(inner) <= 1 or tuple(inner) == tuple(sorted(inner)))
            and not any(type(v) is dict for v in inner.values())
        ):
            return False
        encoded = cls._canonical(body, sort_keys=False)
        digest = hashlib.sha256(encoded).hexdigest()
        return checksum == digest and raw == (
            b'{"body":' + encoded + b',"sha256":"' + digest.encode("ascii") + b'"}'
        )

    @classmethod
    def _decode_frame(cls, raw: bytes, *, proofs: _CanonicalFrameProofs | None = None) -> dict[str, Any]:
        # raw excludes the newline; enforce the same limit as the writer even
        # when a complete oversized frame arrives in a single read chunk.
        if len(raw) + 1 > cls.MAX_FRAME_BYTES:
            raise SpoolCorruptionError("spool frame exceeds 1 MiB limit")
        try:
            envelope = json.loads(raw)
            if not isinstance(envelope, dict) or envelope.keys() != cls._ENVELOPE_KEYS:
                raise SpoolCorruptionError("invalid spool frame envelope schema")
            body = envelope["body"]
            checksum = envelope["sha256"]
            if not isinstance(body, dict) or body.keys() != cls._BODY_KEYS:
                raise SpoolCorruptionError("invalid spool frame body schema")
            version = body["version"]
            if isinstance(version, bool) or not isinstance(version, int) or version != cls.VERSION:
                raise SpoolCorruptionError("unsupported spool frame version")
            if not isinstance(checksum, str):
                raise SpoolCorruptionError("spool frame checksum mismatch")
            if proofs is None or not proofs.matches(raw, checksum):
                expected = hashlib.sha256(cls._canonical(body)).hexdigest()
                if checksum != expected and not cls._matches_legacy_writer(raw, body, checksum):
                    raise SpoolCorruptionError("spool frame checksum mismatch")
            payload = body["payload"]
            if not isinstance(payload, dict):
                raise SpoolCorruptionError("spool frame payload must be an object")
            return payload
        except SpoolCorruptionError:
            raise
        except Exception as exc:
            raise SpoolCorruptionError("invalid complete spool frame") from exc

    def _recover_tail(self, payload_callback=None) -> None:
        """Validate complete frames and optionally inspect each authenticated payload.

        The callback runs only while opening the spool under its exclusive
        owner lease, never on the append path. No metadata sidecar is trusted
        and no complete frame is skipped to obtain the receive-ID floor.
        """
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
                    # Scan by index; compact the completed prefix once per
                    # read chunk rather than moving the remaining bytes for
                    # every frame. Offsets still refer to original file bytes.
                    base = offset - len(pending)
                    consumed = 0
                    while True:
                        boundary = pending.find(b"\n", consumed)
                        if boundary < 0:
                            break
                        raw = bytes(pending[consumed:boundary])
                        payload = self._decode_frame(raw)
                        if payload_callback is not None:
                            payload_callback(payload)
                        consumed = boundary + 1
                        valid_end = base + consumed
                    if consumed:
                        del pending[:consumed]
                    if len(pending) > self.MAX_FRAME_BYTES:
                        raise SpoolCorruptionError("spool frame exceeds 1 MiB limit")
                if valid_end != size:
                    os.ftruncate(self._fd, valid_end)
                    os.fsync(self._fd)
            finally:
                fcntl.flock(self._fd, fcntl.LOCK_UN)

    def _observe_append_phase_locked(self, phase: str, started: int, cpu_started: int) -> None:
        elapsed = max(0, monotonic_ns() - started)
        cpu_elapsed = max(0, thread_time_ns() - cpu_started)
        self._metrics[f"{phase}_count"] += 1
        self._metrics[f"{phase}_total_ns"] += elapsed
        self._metrics[f"{phase}_max_ns"] = max(self._metrics[f"{phase}_max_ns"], elapsed)
        self._metrics[f"{phase}_cpu_total_ns"] += cpu_elapsed
        self._metrics[f"{phase}_cpu_max_ns"] = max(self._metrics[f"{phase}_cpu_max_ns"], cpu_elapsed)
        if phase == "fsync":
            _record_fsync_stalls(self._metrics, elapsed)

    def append_many(self, payloads: list[Mapping[str, Any]]) -> tuple[int, ...]:
        """Append a group of frames with one fsync and all-or-nothing acknowledgement.

        Frames are fully encoded before taking the file lock. If any write or
        fsync fails, the entire unacknowledged group is truncated and fsynced
        before the spool can accept another group.
        """
        if not payloads:
            return ()
        encode_started, encode_cpu = monotonic_ns(), thread_time_ns()
        frames = tuple(self._frame(payload) for payload in payloads)
        batch = b"".join(frames)
        # Capture encode duration before waiting for the append mutex.
        encode_elapsed = max(0, monotonic_ns() - encode_started)
        encode_cpu_elapsed = max(0, thread_time_ns() - encode_cpu)
        lock_started, lock_cpu = monotonic_ns(), thread_time_ns()
        with self._lock:
            self._observe_append_phase_locked("append_lock_wait", lock_started, lock_cpu)
            self._metrics["encode_count"] += 1
            self._metrics["encode_total_ns"] += encode_elapsed
            self._metrics["encode_max_ns"] = max(self._metrics["encode_max_ns"], encode_elapsed)
            self._metrics["encode_cpu_total_ns"] += encode_cpu_elapsed
            self._metrics["encode_cpu_max_ns"] = max(self._metrics["encode_cpu_max_ns"], encode_cpu_elapsed)
            if self._closed:
                raise RuntimeError("durable spool is closed")
            if self._failed_error is not None:
                raise RuntimeError(f"durable spool is fenced: {self._failed_error}")
            lock_started, lock_cpu = monotonic_ns(), thread_time_ns()
            fcntl.flock(self._fd, fcntl.LOCK_EX)
            try:
                self._observe_append_phase_locked("file_lock_wait", lock_started, lock_cpu)
                offset = os.lseek(self._fd, 0, os.SEEK_END)
                if offset != self._durable_end:
                    self._failed_error = "spool size changed outside the durable append owner"
                    with self._read_lock:
                        self._read_fenced = True
                    raise SpoolCorruptionError(self._failed_error)
                if offset + len(batch) > self.max_bytes:
                    raise SpoolFullError("durable spool capacity exhausted; callback admission rejected")
                try:
                    started, cpu_started = monotonic_ns(), thread_time_ns()
                    try:
                        view = memoryview(batch)
                        while view:
                            written = os.write(self._fd, view)
                            if written <= 0:
                                raise OSError("spool append made no forward progress")
                            view = view[written:]
                    finally:
                        self._observe_append_phase_locked("write", started, cpu_started)
                    started, cpu_started = monotonic_ns(), thread_time_ns()
                    try:
                        os.fsync(self._fd)
                    finally:
                        self._observe_append_phase_locked("fsync", started, cpu_started)
                except Exception:
                    try:
                        os.ftruncate(self._fd, offset)
                        os.fsync(self._fd)
                    except Exception as rollback_error:
                        self._failed_error = (
                            f"append rollback could not be made durable: "
                            f"{type(rollback_error).__name__}: {rollback_error}"
                        )[:300]
                        with self._read_lock:
                            self._read_fenced = True
                        raise OSError(
                            "spool append failed and rollback was not durable; spool fenced"
                        ) from rollback_error
                    raise
                # Publish only AFTER the full group has been fsynced. The
                # reader can pin the previous durable prefix even while the
                # next group is inside write/fsync/rollback.
                self._canonical_proofs.remember_fsynced(frames)
                with self._read_lock:
                    self._durable_end = offset + len(batch)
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
        """Compatibility iterator returning the physical frame start and payload."""
        frames = self.replay_with_offsets(after_offset=after_offset)
        try:
            for start, _end, payload in frames:
                yield start, payload
        finally:
            frames.close()

    def replay_with_offsets(
        self, *, after_offset: int = 0
    ) -> Iterator[tuple[int, int, dict[str, Any]]]:
        """Stream verified frames with exact on-disk start/end byte offsets.

        A checkpoint must refer to the bytes actually read, not the length of
        re-serialized JSON. Even a valid differently formatted envelope may
        occupy a different number of bytes than its canonical re-encoding.
        """
        if isinstance(after_offset, bool) or not isinstance(after_offset, int) or after_offset < 0:
            raise ValueError("after_offset must be a non-negative integer")
        # No append lock or flock: the sole owner only extends the
        # published immutable prefix, and rollback truncates *only* bytes
        # beyond it. A dup pins the matching inode across atomic replacement.
        with self._read_lock:
            if self._read_fd is None:
                raise RuntimeError("durable spool is closed")
            if self._read_fenced:
                raise SpoolCorruptionError("durable spool read extent is fenced; reopen to recover")
            snapshot_size = self._durable_end
            if after_offset > snapshot_size:
                raise ValueError("after_offset exceeds spool size")
            read_fd = os.dup(self._read_fd)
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
                base = offset - len(pending)
                consumed = 0
                while True:
                    boundary = pending.find(b"\n", consumed)
                    if boundary < 0:
                        break
                    frame_start = base + consumed
                    raw = bytes(pending[consumed:boundary])
                    consumed = boundary + 1
                    frame_end = base + consumed
                    yield frame_start, frame_end, self._decode_frame(raw, proofs=self._canonical_proofs)
                # Preserve only the incomplete suffix for the next read.
                # Readers that stop early release the pinned fd in finally.
                if consumed:
                    del pending[:consumed]
                if len(pending) > self.MAX_FRAME_BYTES:
                    raise SpoolCorruptionError("spool frame exceeds 1 MiB limit")
            if pending:
                raise SpoolCorruptionError("unterminated spool tail; reopen to recover")
        finally:
            os.close(read_fd)

    @staticmethod
    def _copy_extent(source_fd: int, target_fd: int, offset: int, end: int) -> None:
        while offset < end:
            chunk = os.pread(source_fd, min(64 * 1024, end - offset), offset)
            if not chunk:
                raise SpoolCorruptionError("spool shortened during compaction")
            view = memoryview(chunk)
            while view:
                written = os.write(target_fd, view)
                if written <= 0:
                    raise OSError("spool compaction made no forward progress")
                view = view[written:]
            offset += len(chunk)

    def compact_prefix(self, before_offset: int) -> int:
        """Copy the immutable durable suffix outside the append lock.

        The caller must persist checkpoint zero first. The original file
        remains canonical until the replacement is fsynced and published.
        If concurrent appends outrun the bounded final catch-up, return zero
        without replacement; the caller can restore its committed cursor.
        """
        if isinstance(before_offset, bool) or not isinstance(before_offset, int) or before_offset < 0:
            raise ValueError("before_offset must be a non-negative integer")
        if before_offset == 0:
            return 0
        with self._compaction_lock:
            with self._lock:
                if self._closed:
                    raise RuntimeError("durable spool is closed")
                if self._failed_error is not None:
                    raise RuntimeError("durable spool is fenced")
                old_fd = self._fd
                size = os.fstat(old_fd).st_size
                if size != self._durable_end:
                    self._failed_error = "spool size changed outside the durable append owner"
                    with self._read_lock:
                        self._read_fenced = True
                    raise SpoolCorruptionError(self._failed_error)
                if before_offset > size:
                    raise ValueError("before_offset exceeds spool size")
                if os.pread(old_fd, 1, before_offset - 1) != b"\n":
                    raise ValueError("before_offset must point to a frame boundary")
                read_fd = os.dup(old_fd)
            target_fd = -1
            temporary = None
            replacement_published = False
            try:
                target_fd, temporary = tempfile.mkstemp(
                    prefix=self.path.name + ".", suffix=".compact", dir=self.path.parent,
                )
                # Acknowledged prefix/suffix bytes cannot change: appends only
                # extend the file and failed writes truncate their own group.
                self._copy_extent(read_fd, target_fd, before_offset, size)
                os.fsync(target_fd)
                with self._lock:
                    if self._closed or self._fd != old_fd:
                        raise RuntimeError("durable spool ownership changed during compaction")
                    if self._failed_error is not None:
                        raise RuntimeError("durable spool is fenced")
                    final_size = os.fstat(old_fd).st_size
                    if final_size != self._durable_end or final_size < size:
                        self._failed_error = "spool size changed outside the durable append owner during compaction"
                        with self._read_lock:
                            self._read_fenced = True
                        raise SpoolCorruptionError(self._failed_error)
                    # Bound the copy performed under the append lock. A busy
                    # writer may defer reclamation, but not force a large copy
                    # to block all live acknowledgements.
                    if final_size - size > self.MAX_FRAME_BYTES:
                        return 0
                    fcntl.flock(old_fd, fcntl.LOCK_EX)
                    try:
                        if final_size > size:
                            self._copy_extent(read_fd, target_fd, size, final_size)
                            os.fsync(target_fd)
                        # append_many uses lseek under the single-owner lock;
                        # restore O_APPEND as an additional file-level guard.
                        flags = fcntl.fcntl(target_fd, fcntl.F_GETFL)
                        fcntl.fcntl(target_fd, fcntl.F_SETFL, flags | os.O_APPEND)
                        os.replace(temporary, self.path)
                        self._fd = target_fd
                        target_fd = -1
                        replacement_published = True
                        directory_fd = os.open(
                            self.path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                        )
                        try:
                            os.fsync(directory_fd)
                        finally:
                            os.close(directory_fd)
                        # The directory entry is now durable. Until this
                        # publication, readers can still pin the old inode.
                        with self._read_lock:
                            self._read_fd = self._fd
                            self._durable_end = final_size - before_offset
                        return before_offset
                    except Exception as exc:
                        if replacement_published:
                            # Preserve diagnostic replay of the visible,
                            # fsynced replacement. Admission stays fenced and
                            # recorder restart requires reopening the spool.
                            with self._read_lock:
                                self._read_fd = self._fd
                                self._durable_end = final_size - before_offset
                            self._failed_error = (
                                "compaction replacement published but directory durability "
                                f"is unknown: {type(exc).__name__}: {exc}"
                            )[:300]
                        raise
                    finally:
                        fcntl.flock(old_fd, fcntl.LOCK_UN)
                        if replacement_published:
                            os.close(old_fd)
            finally:
                os.close(read_fd)
                if target_fd >= 0:
                    os.close(target_fd)
                if temporary is not None and not replacement_published:
                    try:
                        os.unlink(temporary)
                    except FileNotFoundError:
                        pass

    def _snapshot_locked(self) -> dict[str, Any]:
        if self._closed:
            return {"enabled": False, "closed": True, "bytes": 0}
        size = os.fstat(self._fd).st_size
        return {
            "enabled": True,
            "closed": False,
            "path": str(self.path),
            "bytes": size,
            "published_durable_bytes": self._durable_end,
            "replay_isolation": "PINNED_DURABLE_EXTENT",
            "durability": "fsync_per_append_batch",
            "integrity": "sha256_per_frame",
            "max_bytes": self.max_bytes,
            "capacity_exhausted": size >= self.max_bytes,
            "failed": self._failed_error is not None,
            "error": self._failed_error,
            **self._metrics,
        }

    def at_verified_durable_end(self, offset: int) -> bool:
        """Hint for the recorder's already validated frame boundary only.

        No public replay cursor validation is bypassed. A later append wakes
        the recorder and remains available on the next normal replay page.
        """
        with self._read_lock:
            if self._read_fd is None:
                raise RuntimeError("durable spool is closed")
            if self._read_fenced:
                raise SpoolCorruptionError("durable spool read extent is fenced; reopen to recover")
            return offset == self._durable_end

    def published_durable_bytes(self) -> int:
        """Read the published extent without joining append/fsync I/O.

        Used only as a compaction eligibility hint. compact_prefix still
        validates the actual inode size and boundary under the owner lock.
        """
        with self._read_lock:
            return self._durable_end

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def try_snapshot(self) -> dict[str, Any] | None:
        """Health readers must not join the append/fsync or compaction lock."""
        if not self._lock.acquire(blocking=False):
            return None
        try:
            return self._snapshot_locked()
        finally:
            self._lock.release()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            try:
                os.fsync(self._fd)
            finally:
                # Invalidate the publication before closing/reusing its fd.
                # Previously pinned duplicates remain independently valid.
                with self._read_lock:
                    self._read_fd = None
                os.close(self._fd)
                fcntl.flock(self._owner_fd, fcntl.LOCK_UN)
                os.close(self._owner_fd)
                self._closed = True

    def __enter__(self) -> "SharedIndexDurableSpool":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()
