"""Google Drive historical-data fetch only.

This entry point discovers requested archive sessions, fetches them into the
isolated verified cache, and returns their local paths and integrity summary.
It deliberately does not import or execute scanner, strategy, or replay code.
The caller decides what analysis/backtest to perform after data is fetched.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
import subprocess
import re
import os
import stat
import errno
import hashlib
import json
import fcntl
from contextlib import contextmanager
from typing import Callable, Sequence

from .archive_integrity import parse_manifest, verify_parts
from .drive_replay_fetch import DriveReplayFetcher, resolve_drive_session
from .multi_session_prepare import PreparationReport, prepare_historical_replay
from .session_inventory import discover_drive_sessions
from .verified_replay_cache import VerifiedReplayCache

_INSTRUMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")

@contextmanager
def _locked_transfer_targets(
    lock_root: str | Path,
    targets: Sequence[tuple[str, str, object]],
):
    """Acquire crash-released locks keyed to the actual destination inode.

    File-backed destinations that refer to the same inode coordinate even if
    opened independently or selected from different source keys. In-memory
    streams fall back to the manifest session/name identity. All cooperating
    workers must use the same lock_root. Lock files are kept
    permanently: unlinking a flock inode can let waiters lock different inodes.
    The kernel releases flock ownership when a process exits or crashes.
    """
    root = Path(lock_root)
    if root.is_symlink():
        raise ValueError("transfer lock root must not be a symlink")
    root.mkdir(parents=True, exist_ok=True)
    if not root.is_dir():
        raise ValueError("transfer lock root must be a directory")

    identities = set()
    for session, name, target in targets:
        identity_count = 0
        target_path = None
        if isinstance(target, (str, Path)):
            target_path = Path(target)
        else:
            target_name = getattr(target, "name", None)
            if isinstance(target_name, (str, Path)):
                target_path = Path(target_name)
        if target_path is not None:
            identities.add(f"path:{target_path.resolve(strict=False)}")
            identity_count += 1
        fileno = getattr(target, "fileno", None)
        if callable(fileno):
            try:
                info = os.fstat(fileno())
                if stat.S_ISREG(info.st_mode):
                    identities.add(f"inode:{info.st_dev}:{info.st_ino}")
                    identity_count += 1
            except (OSError, ValueError):
                # Memory streams and wrappers without a real descriptor use
                # their stable source identity as a conservative fallback.
                pass
        if identity_count == 0:
            identities.add(f"source:{session}\\0{name}")
    lock_names = sorted(
        hashlib.sha256(identity.encode("utf-8")).hexdigest() + ".lock"
        for identity in identities
    )
    descriptors: list[int] = []
    try:
        for lock_name in lock_names:
            path = root / lock_name
            flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
            flags |= getattr(os, "O_CLOEXEC", 0)
            fd = os.open(path, flags, 0o600)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise ValueError("transfer lock entry is not a regular file")
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except Exception:
                os.close(fd)
                raise
            descriptors.append(fd)
        yield
    finally:
        for fd in reversed(descriptors):
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)



@dataclass(frozen=True)
class FetchedFile:
    """One manifest-listed file from a checksum-verified fetched session."""

    session: str
    name: str
    bytes: int
    sha256: str
    local_path: Path


@dataclass(frozen=True)
class DriveDataFetchResult:
    """Verified historical files made available locally; no backtest executed."""

    instrument: str
    discovered_sessions: tuple[str, ...]
    preparation: PreparationReport
    error: str | None = None
    pending_sessions: tuple[str, ...] = ()
    _cache: VerifiedReplayCache | None = field(default=None, repr=False, compare=False)

    @property
    def complete(self) -> bool:
        return self.preparation.complete and self.error is None and not self.pending_sessions

    @property
    def fetched_sessions(self):
        return self.preparation.ready

    @property
    def failed_sessions(self):
        return self.preparation.failed

    @property
    def session_progress(self) -> tuple[dict[str, object], ...]:
        """Return a stable per-session state ledger for this fetch invocation.

        States are limited to data acquisition: verified, failed, pending,
        or unavailable. Failed discovered sessions remain pending for explicit
        retry, while dates absent from Drive are never marked retryable.
        """
        discovered = set(self.discovered_sessions)
        ready = {item.session for item in self.fetched_sessions}
        failures = dict(self.failed_sessions)
        sessions = sorted(ready | set(failures) | set(self.pending_sessions))
        progress = []
        for session in sessions:
            if session in ready:
                state = "verified"
                reason = None
            elif session in failures:
                reason = failures[session]
                state = "failed" if session in discovered else "unavailable"
            else:
                state = "pending"
                reason = None
            progress.append({
                "session": session,
                "status": state,
                "retryable": state == "failed",
                "reason": reason,
            })
        return tuple(progress)

    @property
    def retryable_sessions(self) -> tuple[str, ...]:
        """Discovered sessions that failed and can be explicitly retried.

        Dates absent from Drive are excluded: they cannot be fetched until
        they appear in the remote archive inventory.
        """
        discovered = set(self.discovered_sessions)
        return tuple(session for session, _ in self.failed_sessions
                     if session in discovered)

    def to_receipt(self) -> dict[str, object]:
        """Return a JSON-serializable, freshly verified data hand-off receipt.

        The receipt describes fetched files and gaps only; it contains no
        strategy, scanner, signal, or backtest interpretation.
        """
        files = self.files
        receipt = {
            "schema_version": 1,
            "kind": "drive_historical_data_fetch",
            "complete": self.complete,
            "instrument_cache_namespace": self.instrument,
            "error": self.error,
            "discovered_sessions": list(self.discovered_sessions),
            "fetched_sessions": [
                {
                    "session": item.session,
                    "source": item.source,
                    "local_path": str(item.path),
                    "part_count": item.part_count,
                    "total_bytes": item.total_bytes,
                }
                for item in self.fetched_sessions
            ],
            "failed_sessions": [
                {"session": session, "reason": reason}
                for session, reason in self.failed_sessions
            ],
            "retryable_sessions": list(self.retryable_sessions),
            "pending_sessions": list(self.pending_sessions),
            "session_progress": list(self.session_progress),
            "files": [
                {
                    "session": item.session,
                    "name": item.name,
                    "bytes": item.bytes,
                    "sha256": item.sha256,
                    "local_path": str(item.local_path),
                }
                for item in files
            ],
        }
        canonical = json.dumps(
            receipt, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return {
            **receipt,
            "receipt_sha256": hashlib.sha256(canonical).hexdigest(),
        }

    def write_fetch_receipt(
        self, path: str | Path, *, replace: bool = False
    ) -> dict[str, object]:
        """Persist a freshly verified fetch receipt with atomic publication.

        The receipt is staged in the destination directory, fsynced, then
        published without clobbering an existing file unless replace=True.
        The caller owns the receipt location and its later retention.
        """
        if type(replace) is not bool:
            raise TypeError("replace must be a boolean")
        target = Path(os.path.abspath(Path(path)))
        if not target.parent.is_dir():
            raise ValueError("fetch receipt parent directory must already exist")
        for component in (target, *target.parents):
            if component.is_symlink():
                raise ValueError("fetch receipt path contains a symlink component")
        receipt = self.to_receipt()
        encoded = (json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        temporary = None
        lock_root = target.parent / ".drive-fetch-receipt-locks"
        with _locked_transfer_targets(
            lock_root, [("__fetch_receipt__", "receipt", target)]
        ):
            for component in (target, *target.parents):
                if component.is_symlink():
                    raise ValueError("fetch receipt path contains a symlink component")
            if target.exists() and not replace:
                raise FileExistsError(target)
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
            flags |= getattr(os, "O_CLOEXEC", 0)
            for attempt in range(10):
                suffix = hashlib.sha256(
                    (str(os.getpid()) + ":" + str(attempt) + ":" + str(id(encoded))).encode()
                ).hexdigest()[:16]
                candidate = target.parent / ("." + target.name + "." + suffix + ".tmp")
                try:
                    fd = os.open(candidate, flags, 0o600)
                    temporary = candidate
                    break
                except FileExistsError:
                    continue
            else:
                raise FileExistsError("could not allocate a unique fetch receipt staging file")
            try:
                view = memoryview(encoded)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short write while creating fetch receipt")
                    view = view[written:]
                os.fsync(fd)
            except Exception:
                os.close(fd)
                try:
                    temporary.unlink()
                except OSError:
                    pass
                raise
            else:
                os.close(fd)
            try:
                if replace:
                    os.replace(temporary, target)
                    temporary = None
                else:
                    os.link(temporary, target, follow_symlinks=False)
                    temporary.unlink()
                    temporary = None
                directory_fd = os.open(
                    target.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
                )
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            finally:
                if temporary is not None:
                    try:
                        temporary.unlink()
                    except OSError:
                        pass
        return receipt

    def load_fetch_receipt(
        self, path: str | Path, *, max_bytes: int = 4 * 1024 * 1024
    ) -> dict[str, object]:
        """Read a bounded persisted receipt and bind it to this live fetch result.

        Rejects symlink components, non-regular files, oversized or changing
        files, invalid UTF-8/JSON, and duplicate JSON object keys. The receipt
        is then checked against the current verified cache via
        validate_fetch_receipt().
        """
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        target = Path(os.path.abspath(Path(path)))
        directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        directory_flags |= getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        parent_fd = os.open(target.anchor, directory_flags)
        fd = None
        try:
            # Resolve every directory component relative to the already-open
            # parent descriptor. This prevents a concurrent path replacement
            # from redirecting the final open through a symlinked ancestor.
            for component in target.parts[1:-1]:
                next_fd = os.open(
                    component, directory_flags, dir_fd=parent_fd
                )
                os.close(parent_fd)
                parent_fd = next_fd
            # Non-blocking open ensures a FIFO/device substituted at the
            # final path cannot hang the receipt loader before fstat rejects it.
            file_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            file_flags |= getattr(os, "O_CLOEXEC", 0)
            file_flags |= getattr(os, "O_NONBLOCK", 0)
            fd = os.open(target.name, file_flags, dir_fd=parent_fd)
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode):
                raise ValueError("fetch receipt must be a regular file")
            if before.st_size > max_bytes:
                raise ValueError("fetch receipt exceeds max_bytes")
            chunks = []
            remaining = max_bytes + 1
            while remaining:
                chunk = os.read(fd, min(1024 * 1024, remaining))
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            after = os.fstat(fd)
            raw = b"".join(chunks)
            if len(raw) > max_bytes:
                raise ValueError("fetch receipt exceeds max_bytes")
            stable_before = (
                before.st_dev, before.st_ino, before.st_size,
                before.st_mtime_ns, before.st_ctime_ns,
            )
            stable_after = (
                after.st_dev, after.st_ino, after.st_size,
                after.st_mtime_ns, after.st_ctime_ns,
            )
            if stable_before != stable_after or len(raw) != after.st_size:
                raise ValueError("fetch receipt changed while being read")
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ValueError(
                    "fetch receipt path contains a symlink component"
                ) from exc
            raise
        finally:
            if fd is not None:
                os.close(fd)
            os.close(parent_fd)

        def reject_duplicate_keys(pairs):
            parsed = {}
            for key, value in pairs:
                if key in parsed:
                    raise ValueError("fetch receipt contains duplicate JSON keys")
                parsed[key] = value
            return parsed

        def reject_nonstandard_constant(value):
            raise ValueError("fetch receipt contains a non-standard JSON constant")

        try:
            receipt = json.loads(
                raw.decode("utf-8"),
                object_pairs_hook=reject_duplicate_keys,
                parse_constant=reject_nonstandard_constant,
            )
        except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
            raise ValueError("fetch receipt is not valid bounded UTF-8 JSON") from exc
        return self.validate_fetch_receipt(receipt)

    def validate_fetch_receipt(self, receipt: object) -> dict[str, object]:
        """Validate a persisted fetch hand-off receipt against this live result.

        The digest detects accidental edits; equality with a freshly generated
        receipt also rechecks current cache files and all fetch/session metadata.
        This is not authentication and does not execute downstream analysis.
        """
        if not isinstance(receipt, dict):
            raise TypeError("fetch receipt must be a dictionary")
        if set(receipt) != {
            "schema_version", "kind", "complete", "instrument_cache_namespace",
            "error", "discovered_sessions", "fetched_sessions", "failed_sessions",
            "retryable_sessions", "pending_sessions", "session_progress", "files",
            "receipt_sha256",
        }:
            raise ValueError("fetch receipt fields do not match schema")
        supplied_digest = receipt["receipt_sha256"]
        if not isinstance(supplied_digest, str):
            raise ValueError("fetch receipt digest must be a string")
        unsigned = {key: value for key, value in receipt.items()
                    if key != "receipt_sha256"}
        canonical = json.dumps(
            unsigned, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        if hashlib.sha256(canonical).hexdigest() != supplied_digest:
            raise ValueError("fetch receipt digest mismatch")
        current = self.to_receipt()
        if receipt != current:
            raise ValueError("fetch receipt does not match current verified fetch result")
        return dict(receipt)

    def read_file(self, *, session: str, name: str, max_bytes: int) -> bytes:
        """Read one verified archive part as opaque bytes with a caller-set cap.

        No CSV/JSON schema, columns, indicators, or strategy assumptions are
        applied. The cache lock is held while the manifest and bytes are
        re-verified and read, preventing concurrent cache publication.
        """
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        if not isinstance(session, str) or not isinstance(name, str):
            raise TypeError("session and name must be strings")
        if name in {"", ".", "..", "manifest.json"} or "/" in name or "\\" in name:
            raise ValueError("name must be a manifest-listed part filename")
        if self._cache is None:
            raise ValueError("cache lock is unavailable for file reads")
        matched = next((item for item in self.fetched_sessions
                        if item.session == session), None)
        if matched is None:
            raise KeyError(f"session is not verified in this result: {session}")
        # First obtain a complete locked manifest/inventory/checksum audit.
        inventory = self.files
        item = next((entry for entry in inventory
                     if entry.session == session and entry.name == name), None)
        if item is None:
            raise KeyError(f"file is not listed in the verified manifest: {session}/{name}")
        if item.bytes > max_bytes:
            raise ValueError(
                f"file exceeds caller limit: {item.bytes} bytes > {max_bytes} bytes"
            )
        # Then hold the cache lock across the bounded read and verify the
        # exact bytes again, closing the gap between inventory and hand-off.
        with self._cache.locked():
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(item.local_path, flags | getattr(os, "O_NONBLOCK", 0))
            try:
                before = os.fstat(fd)
                if not stat.S_ISREG(before.st_mode) or before.st_size != item.bytes:
                    raise ValueError("verified file changed before read")
                chunks = []
                remaining = max_bytes + 1
                while remaining:
                    chunk = os.read(fd, min(1024 * 1024, remaining))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    remaining -= len(chunk)
                payload = b"".join(chunks)
                after = os.fstat(fd)
                if (len(payload) != item.bytes or
                    (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) !=
                    (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) or
                    hashlib.sha256(payload).hexdigest() != item.sha256):
                    raise ValueError("verified file changed during read or checksum mismatch")
                return payload
            finally:
                os.close(fd)


    def create_transfer_plan(
        self,
        *,
        selections: Sequence[tuple[str, str]],
        max_file_bytes: int,
        max_total_bytes: int,
    ) -> dict[str, object]:
        """Create a portable, manifest-bound plan for an operator's exact files.

        The plan records only selected filenames, sizes, and SHA-256 values.
        Its digest detects accidental edits; it is not a cryptographic
        signature or proof of who created the plan.
        """
        if type(max_file_bytes) is not int or max_file_bytes < 1:
            raise ValueError("max_file_bytes must be a positive integer")
        if type(max_total_bytes) is not int or max_total_bytes < 1:
            raise ValueError("max_total_bytes must be a positive integer")
        if isinstance(selections, (str, bytes)) or not isinstance(selections, Sequence):
            raise TypeError("selections must be a sequence of (session, filename) pairs")
        requested = tuple(selections)
        if not requested:
            raise ValueError("selections must contain at least one file")
        inventory = self.files
        by_key = {(entry.session, entry.name): entry for entry in inventory}
        selected = []
        seen = set()
        total = 0
        for selection in requested:
            if (not isinstance(selection, (tuple, list)) or len(selection) != 2 or
                not all(isinstance(value, str) for value in selection)):
                raise TypeError("each selection must be a (session, filename) string pair")
            key = (selection[0], selection[1])
            if key in seen:
                raise ValueError(f"duplicate file selection: {key[0]}/{key[1]}")
            seen.add(key)
            entry = by_key.get(key)
            if entry is None:
                raise KeyError(f"file is not listed in the verified manifest: {key[0]}/{key[1]}")
            if entry.bytes > max_file_bytes:
                raise ValueError(f"file exceeds per-file limit: {key[0]}/{key[1]}")
            total += entry.bytes
            if total > max_total_bytes:
                raise ValueError("selected files exceed aggregate limit")
            selected.append({
                "session": entry.session,
                "name": entry.name,
                "bytes": entry.bytes,
                "sha256": entry.sha256,
            })
        payload = {
            "schema_version": 1,
            "kind": "operator_selected_drive_transfer_plan",
            "max_file_bytes": max_file_bytes,
            "max_total_bytes": max_total_bytes,
            "total_bytes": total,
            "files": selected,
        }
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return {**payload, "plan_sha256": hashlib.sha256(canonical).hexdigest()}

    def validate_transfer_plan(
        self, plan: object
    ) -> tuple[FetchedFile, ...]:
        """Validate a saved transfer plan against current verified cache contents."""
        if not isinstance(plan, dict):
            raise TypeError("transfer plan must be a dictionary")
        required = {
            "schema_version", "kind", "max_file_bytes", "max_total_bytes",
            "total_bytes", "files", "plan_sha256",
        }
        if set(plan) != required:
            raise ValueError("transfer plan fields do not match schema")
        if plan["schema_version"] != 1 or plan["kind"] != "operator_selected_drive_transfer_plan":
            raise ValueError("unsupported transfer plan schema or kind")
        for key in ("max_file_bytes", "max_total_bytes", "total_bytes"):
            if type(plan[key]) is not int or plan[key] < 0:
                raise ValueError(f"invalid transfer plan {key}")
        if plan["max_file_bytes"] < 1 or plan["max_total_bytes"] < 1:
            raise ValueError("transfer plan limits must be positive")
        if not isinstance(plan["files"], list) or not plan["files"]:
            raise ValueError("transfer plan files must be a non-empty list")
        unsigned = {key: plan[key] for key in required if key != "plan_sha256"}
        canonical = json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8")
        expected_digest = hashlib.sha256(canonical).hexdigest()
        if not isinstance(plan["plan_sha256"], str) or plan["plan_sha256"] != expected_digest:
            raise ValueError("transfer plan digest mismatch")

        inventory = self.files
        by_key = {(entry.session, entry.name): entry for entry in inventory}
        resolved = []
        seen = set()
        total = 0
        for item in plan["files"]:
            if not isinstance(item, dict) or set(item) != {"session", "name", "bytes", "sha256"}:
                raise ValueError("invalid transfer plan file entry")
            session, name = item["session"], item["name"]
            if not isinstance(session, str) or not isinstance(name, str):
                raise ValueError("invalid transfer plan file identity")
            key = (session, name)
            if key in seen:
                raise ValueError("duplicate file in transfer plan")
            seen.add(key)
            current = by_key.get(key)
            if current is None:
                raise ValueError(f"planned file is no longer in verified inventory: {session}/{name}")
            if (type(item["bytes"]) is not int or item["bytes"] != current.bytes or
                item["sha256"] != current.sha256):
                raise ValueError(f"planned file fingerprint changed: {session}/{name}")
            if current.bytes > plan["max_file_bytes"]:
                raise ValueError("planned file exceeds per-file limit")
            total += current.bytes
            if total > plan["max_total_bytes"]:
                raise ValueError("planned files exceed aggregate limit")
            resolved.append(current)
        if total != plan["total_bytes"]:
            raise ValueError("transfer plan total_bytes does not match selected files")
        return tuple(resolved)

    def validate_transfer_execution_receipt(
        self, *, plan: object, receipt: object
    ) -> tuple[dict[str, object], ...]:
        """Validate a persisted execution receipt against its exact transfer plan.

        This checks structure and consistency, not authenticity. The plan is
        revalidated against the current Drive cache first. A receipt must retain
        exact file order/fingerprints and obey the executor's fail-fast ledger:
        verified files first, optionally one failed file, then pending files.
        """
        resolved = self.validate_transfer_plan(plan)
        if not isinstance(receipt, dict):
            raise TypeError("execution receipt must be a dictionary")
        if set(receipt) != {"schema_version", "kind", "complete", "plan_sha256", "files"}:
            raise ValueError("execution receipt fields do not match schema")
        if (receipt["schema_version"] != 1 or
            receipt["kind"] != "drive_transfer_execution_receipt"):
            raise ValueError("unsupported transfer execution receipt schema or kind")
        if type(receipt["complete"]) is not bool:
            raise ValueError("execution receipt complete must be a boolean")
        if receipt["plan_sha256"] != plan["plan_sha256"]:
            raise ValueError("execution receipt belongs to a different transfer plan")
        entries = receipt["files"]
        if not isinstance(entries, list) or len(entries) != len(resolved):
            raise ValueError("execution receipt file ledger does not match transfer plan")

        normalized: list[dict[str, object]] = []
        saw_failure = False
        saw_pending = False
        for expected, entry in zip(resolved, entries):
            if not isinstance(entry, dict) or set(entry) != {
                "session", "name", "bytes", "sha256", "status", "bytes_present", "error"
            }:
                raise ValueError("invalid execution receipt file entry")
            identity = (expected.session, expected.name, expected.bytes, expected.sha256)
            recorded = (entry["session"], entry["name"], entry["bytes"], entry["sha256"])
            if recorded != identity:
                raise ValueError("execution receipt file order or fingerprint differs from plan")
            status = entry["status"]
            present = entry["bytes_present"]
            error = entry["error"]
            if status == "verified":
                if saw_failure or saw_pending or type(present) is not int or present != expected.bytes or error is not None:
                    raise ValueError("invalid verified file state in execution receipt")
            elif status == "failed":
                if saw_failure or saw_pending or error is None or not isinstance(error, str) or not error:
                    raise ValueError("invalid failed file state in execution receipt")
                if present is not None and (type(present) is not int or not 0 <= present <= expected.bytes):
                    raise ValueError("invalid failed file byte count in execution receipt")
                saw_failure = True
            elif status == "pending":
                if not saw_failure or present is not None or error is not None:
                    raise ValueError("pending files must follow a failed file and have no byte count")
                saw_pending = True
            else:
                raise ValueError(f"unknown execution receipt file status: {status!r}")
            normalized.append(dict(entry))

        complete = all(item["status"] == "verified" for item in normalized)
        if receipt["complete"] is not complete:
            raise ValueError("execution receipt complete flag disagrees with its file ledger")
        return tuple(normalized)

    def execute_transfer_plan(
        self,
        *,
        plan: object,
        destinations: dict[tuple[str, str], object],
        lock_root: str | Path,
        chunk_bytes: int = 1024 * 1024,
        prior_receipt: object | None = None,
    ) -> dict[str, object]:
        """Execute an operator-selected transfer plan in its declared order.

        Every destination is supplied by the caller and keyed by the exact
        (session, filename) pair. Transfers are sequential and resumable; the
        first failure stops execution and leaves later files explicitly pending.
        No file is selected, decoded, filtered, or interpreted by this method.
        The returned receipt is JSON-serializable and contains no destination
        paths. The caller owns durable receipt storage and atomic publication.
        lock_root is a caller-supplied directory shared by cooperating workers;
        every target lock is acquired in deterministic order before any write.
        Kernel-managed locks release automatically after a process crash.
        On process restart, pass the saved prior_receipt; it is validated against
        the plan, while destination bytes are independently rechecked rather
        than trusted or skipped based on receipt claims.
        """
        if type(chunk_bytes) is not int or chunk_bytes < 1:
            raise ValueError("chunk_bytes must be a positive integer")
        resolved = self.validate_transfer_plan(plan)
        if prior_receipt is not None:
            self.validate_transfer_execution_receipt(plan=plan, receipt=prior_receipt)
        if not isinstance(destinations, dict):
            raise TypeError("destinations must map (session, filename) pairs to binary targets")
        planned_keys = [(item.session, item.name) for item in resolved]
        supplied_keys = set(destinations)
        if supplied_keys != set(planned_keys):
            missing = [key for key in planned_keys if key not in supplied_keys]
            extra = [key for key in supplied_keys if key not in set(planned_keys)]
            raise ValueError(f"destination mapping mismatch: missing={missing}, extra={extra}")
        for key in planned_keys:
            target = destinations[key]
            if not all(callable(getattr(target, attr, None))
                       for attr in ("read", "write", "seek", "tell", "flush")):
                raise TypeError(f"destination for {key[0]}/{key[1]} must be seekable binary read/write")

        entries: list[dict[str, object]] = []
        stopped = False
        # Acquire the complete lock set before the first destination is touched.
        # Sorted lock identities prevent deadlocks when plans overlap.
        lock_targets = [
            (item.session, item.name, destinations[(item.session, item.name)])
            for item in resolved
        ]
        with _locked_transfer_targets(lock_root, lock_targets):
            for item in resolved:
                key = (item.session, item.name)
                if stopped:
                    entries.append({
                        "session": item.session, "name": item.name,
                        "bytes": item.bytes, "sha256": item.sha256,
                        "status": "pending", "bytes_present": None, "error": None,
                    })
                    continue
                target = destinations[key]
                try:
                    copied = self.resume_stream_file_to(
                        session=item.session, name=item.name, destination=target,
                        max_bytes=int(plan["max_file_bytes"]), chunk_bytes=chunk_bytes,
                    )
                    entries.append({
                        "session": item.session, "name": item.name,
                        "bytes": item.bytes, "sha256": item.sha256,
                        "status": "verified", "bytes_present": copied, "error": None,
                    })
                except Exception as exc:
                    try:
                        target.seek(0, os.SEEK_END)
                        present = target.tell()
                    except Exception:
                        present = None
                    entries.append({
                        "session": item.session, "name": item.name,
                        "bytes": item.bytes, "sha256": item.sha256,
                        "status": "failed", "bytes_present": present,
                        "error": f"{type(exc).__name__}: {exc}",
                    })
                    stopped = True

        complete = all(entry["status"] == "verified" for entry in entries)
        return {
            "schema_version": 1,
            "kind": "drive_transfer_execution_receipt",
            "complete": complete,
            "plan_sha256": plan["plan_sha256"],
            "files": entries,
        }

    def stream_file_to(
        self,
        *,
        session: str,
        name: str,
        destination: object,
        max_bytes: int,
        chunk_bytes: int = 1024 * 1024,
    ) -> int:
        """Stream one verified opaque file to a caller-owned binary writer.

        Memory use is bounded by chunk_bytes. The destination is deliberately
        caller-owned: if an I/O or integrity error occurs after writing starts,
        it may contain a partial payload. Callers needing atomic publication
        should stream to a temporary file and rename it only after this method
        returns successfully.
        """
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        if type(chunk_bytes) is not int or chunk_bytes < 1 or chunk_bytes > max_bytes:
            raise ValueError("chunk_bytes must be positive and no greater than max_bytes")
        writer = getattr(destination, "write", None)
        if not callable(writer):
            raise TypeError("destination must provide a binary write(bytes) method")
        if not isinstance(session, str) or not isinstance(name, str):
            raise TypeError("session and name must be strings")
        if name in {"", ".", "..", "manifest.json"} or "/" in name or "\\" in name:
            raise ValueError("name must be a manifest-listed part filename")
        if self._cache is None:
            raise ValueError("cache lock is unavailable for file reads")
        inventory = self.files
        item = next((entry for entry in inventory
                     if entry.session == session and entry.name == name), None)
        if item is None:
            raise KeyError(f"file is not listed in the verified manifest: {session}/{name}")
        if item.bytes > max_bytes:
            raise ValueError(
                f"file exceeds caller limit: {item.bytes} bytes > {max_bytes} bytes"
            )

        digest = hashlib.sha256()
        written = 0
        with self._cache.locked():
            fd = os.open(
                item.local_path,
                os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0),
            )
            try:
                before = os.fstat(fd)
                if not stat.S_ISREG(before.st_mode) or before.st_size != item.bytes:
                    raise ValueError("verified file changed before streaming")
                while True:
                    chunk = os.read(fd, chunk_bytes)
                    if not chunk:
                        break
                    written += len(chunk)
                    if written > max_bytes or written > item.bytes:
                        raise ValueError("verified file exceeded its declared size while streaming")
                    result = writer(chunk)
                    if result != len(chunk):
                        raise OSError("destination performed a short binary write")
                    digest.update(chunk)
                after = os.fstat(fd)
                if (written != item.bytes or
                    (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) !=
                    (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) or
                    digest.hexdigest() != item.sha256):
                    raise ValueError("verified file changed during streaming or checksum mismatch")
            finally:
                os.close(fd)
        return written

    def resume_stream_file_to(
        self,
        *,
        session: str,
        name: str,
        destination: object,
        max_bytes: int,
        chunk_bytes: int = 1024 * 1024,
    ) -> int:
        """Resume a verified file transfer into a seekable binary read/write target.

        Existing destination bytes must exactly match the source prefix. A
        mismatch or oversized partial target fails closed without truncating
        or overwriting it. On success the complete destination content is
        byte-for-byte verified against the manifest SHA-256. If interrupted,
        call again with the same open mode (for example r+b) and target.
        """
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        if type(chunk_bytes) is not int or chunk_bytes < 1 or chunk_bytes > max_bytes:
            raise ValueError("chunk_bytes must be positive and no greater than max_bytes")
        if not isinstance(session, str) or not isinstance(name, str):
            raise TypeError("session and name must be strings")
        if name in {"", ".", "..", "manifest.json"} or "/" in name or "\\" in name:
            raise ValueError("name must be a manifest-listed part filename")
        required = ("read", "write", "seek", "tell")
        if any(not callable(getattr(destination, attr, None)) for attr in required):
            raise TypeError("destination must be a seekable binary read/write file")
        if self._cache is None:
            raise ValueError("cache lock is unavailable for file reads")

        inventory = self.files
        item = next((entry for entry in inventory
                     if entry.session == session and entry.name == name), None)
        if item is None:
            raise KeyError(f"file is not listed in the verified manifest: {session}/{name}")
        if item.bytes > max_bytes:
            raise ValueError(
                f"file exceeds caller limit: {item.bytes} bytes > {max_bytes} bytes"
            )

        destination.seek(0, os.SEEK_END)
        existing = destination.tell()
        if type(existing) is not int or existing < 0 or existing > item.bytes:
            raise ValueError("partial destination length is outside the verified file size")

        digest = hashlib.sha256()
        copied = 0
        with self._cache.locked():
            fd = os.open(item.local_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
            try:
                before = os.fstat(fd)
                if not stat.S_ISREG(before.st_mode) or before.st_size != item.bytes:
                    raise ValueError("verified file changed before resume")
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
                while True:
                    chunk = os.read(fd, chunk_bytes)
                    if not chunk:
                        break
                    copied += len(chunk)
                    if copied > max_bytes or copied > item.bytes:
                        raise ValueError("verified file exceeded its declared size while resuming")
                    result = destination.write(chunk)
                    if result != len(chunk):
                        raise OSError("destination performed a short binary write")
                    digest.update(chunk)

                destination.flush()
                after = os.fstat(fd)
                if (copied != item.bytes or
                    (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) !=
                    (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) or
                    digest.hexdigest() != item.sha256):
                    raise ValueError("verified file changed during resume or checksum mismatch")
                destination.seek(0, os.SEEK_END)
                if destination.tell() != item.bytes:
                    raise ValueError("destination size does not match verified source")
            finally:
                os.close(fd)
        return copied

    def validate_publication_reconciliation_receipt(
        self, *, plan: object, receipt: object
    ) -> tuple[dict[str, object], ...]:
        """Validate a persisted publication audit against its exact plan.

        This validates receipt structure and plan binding only. It does not
        prove the destination still exists or remains unchanged; call
        reconcile_published_files() to independently inspect live bytes.
        """
        resolved = self.validate_transfer_plan(plan)
        if not isinstance(receipt, dict):
            raise TypeError("publication reconciliation receipt must be a dictionary")
        if set(receipt) != {"schema_version", "kind", "complete", "plan_sha256", "files"}:
            raise ValueError("publication reconciliation receipt fields do not match schema")
        if (receipt["schema_version"] != 1 or
            receipt["kind"] != "drive_transfer_publication_reconciliation"):
            raise ValueError("unsupported publication reconciliation receipt schema or kind")
        if type(receipt["complete"]) is not bool:
            raise ValueError("publication reconciliation complete must be a boolean")
        if receipt["plan_sha256"] != plan["plan_sha256"]:
            raise ValueError("publication reconciliation receipt belongs to a different plan")
        entries = receipt["files"]
        if not isinstance(entries, list) or len(entries) != len(resolved):
            raise ValueError("publication reconciliation ledger does not match transfer plan")

        normalized: list[dict[str, object]] = []
        for expected, entry in zip(resolved, entries):
            required = {
                "session", "name", "bytes", "sha256", "destination_path",
                "status", "bytes_present", "error",
            }
            if not isinstance(entry, dict) or set(entry) != required:
                raise ValueError("invalid publication reconciliation file entry")
            if (entry["session"], entry["name"], entry["bytes"], entry["sha256"]) != (
                expected.session, expected.name, expected.bytes, expected.sha256
            ):
                raise ValueError("publication receipt file order or fingerprint differs from plan")
            path = entry["destination_path"]
            if not isinstance(path, str) or not path or not Path(path).is_absolute():
                raise ValueError("publication receipt destination_path must be an absolute path")
            status, present, error = entry["status"], entry["bytes_present"], entry["error"]
            if status == "verified":
                if present != expected.bytes or type(present) is not int or error is not None:
                    raise ValueError("invalid verified publication receipt entry")
            elif status == "missing":
                if present is not None or error != "destination file is missing":
                    raise ValueError("invalid missing publication receipt entry")
            elif status == "mismatch":
                if (error is None or not isinstance(error, str) or not error or
                    (present is not None and (type(present) is not int or present < 0))):
                    raise ValueError("invalid mismatched publication receipt entry")
            else:
                raise ValueError(f"unknown publication reconciliation status: {status!r}")
            normalized.append(dict(entry))

        complete = all(entry["status"] == "verified" for entry in normalized)
        if receipt["complete"] is not complete:
            raise ValueError("publication reconciliation complete flag disagrees with ledger")
        return tuple(normalized)

    def reconcile_published_files(
        self,
        *,
        plan: object,
        destinations: dict[tuple[str, str], str | Path],
        lock_root: str | Path,
        chunk_bytes: int = 1024 * 1024,
        prior_receipt: object | None = None,
    ) -> dict[str, object]:
        """Reconcile a saved transfer plan with files actually present on disk.

        The caller supplies the exact destination for every planned file.
        This read-only audit independently checks regular-file type, size,
        stable metadata, and SHA-256 under the shared transfer locks. Missing
        or mismatched outputs are reported, never repaired or overwritten.
        The returned JSON receipt can be persisted and regenerated after a
        restart; its digest is a consistency marker, not an authentication
        signature. No payload is decoded or interpreted.
        """
        if type(chunk_bytes) is not int or chunk_bytes < 1:
            raise ValueError("chunk_bytes must be a positive integer")
        resolved = self.validate_transfer_plan(plan)
        if prior_receipt is not None:
            self.validate_publication_reconciliation_receipt(plan=plan, receipt=prior_receipt)
        if not isinstance(destinations, dict):
            raise TypeError("destinations must map (session, filename) pairs to filesystem paths")
        planned_keys = [(item.session, item.name) for item in resolved]
        if set(destinations) != set(planned_keys):
            missing = [key for key in planned_keys if key not in destinations]
            extra = [key for key in destinations if key not in set(planned_keys)]
            raise ValueError(f"destination mapping mismatch: missing={missing}, extra={extra}")

        paths: dict[tuple[str, str], Path] = {}
        for key in planned_keys:
            value = destinations[key]
            if not isinstance(value, (str, Path)):
                raise TypeError(f"destination for {key[0]}/{key[1]} must be a filesystem path")
            path = Path(value)
            if not path.is_absolute():
                path = Path.cwd() / path
            path = Path(os.path.abspath(path))
            if path in paths.values():
                raise ValueError("each planned file must have a distinct destination path")
            paths[key] = path

        lock_targets = [(item.session, item.name, paths[(item.session, item.name)])
                        for item in resolved]
        entries: list[dict[str, object]] = []
        with _locked_transfer_targets(lock_root, lock_targets):
            for item in resolved:
                key = (item.session, item.name)
                path = paths[key]
                status = "mismatch"
                present = None
                error = None
                try:
                    # Reject symlinked ancestors as well as a symlink leaf;
                    # otherwise a seemingly safe path could escape its intended
                    # output tree through a redirected parent directory.
                    for component in (path, *path.parents):
                        if component.is_symlink():
                            raise ValueError("destination path contains a symlink component")
                    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
                    try:
                        before = os.fstat(fd)
                        if not stat.S_ISREG(before.st_mode):
                            raise ValueError("destination is not a regular file")
                        present = before.st_size
                        if present != item.bytes:
                            raise ValueError(
                                f"size mismatch: expected {item.bytes}, found {present}"
                            )
                        digest = hashlib.sha256()
                        total = 0
                        while True:
                            chunk = os.read(fd, chunk_bytes)
                            if not chunk:
                                break
                            total += len(chunk)
                            if total > item.bytes:
                                raise ValueError("destination grew beyond expected size")
                            digest.update(chunk)
                        after = os.fstat(fd)
                        stable_before = (
                            before.st_dev, before.st_ino, before.st_size,
                            before.st_mtime_ns, before.st_ctime_ns,
                        )
                        stable_after = (
                            after.st_dev, after.st_ino, after.st_size,
                            after.st_mtime_ns, after.st_ctime_ns,
                        )
                        if stable_before != stable_after:
                            raise ValueError("destination changed during reconciliation")
                        if total != item.bytes or digest.hexdigest() != item.sha256:
                            raise ValueError("destination SHA-256 does not match Drive manifest")
                        status = "verified"
                    finally:
                        os.close(fd)
                except FileNotFoundError:
                    status = "missing"
                    error = "destination file is missing"
                except (OSError, ValueError) as exc:
                    status = "mismatch"
                    error = f"{type(exc).__name__}: {exc}"

                entries.append({
                    "session": item.session,
                    "name": item.name,
                    "bytes": item.bytes,
                    "sha256": item.sha256,
                    "destination_path": str(path),
                    "status": status,
                    "bytes_present": present,
                    "error": error,
                })

        complete = all(entry["status"] == "verified" for entry in entries)
        return {
            "schema_version": 1,
            "kind": "drive_transfer_publication_reconciliation",
            "complete": complete,
            "plan_sha256": plan["plan_sha256"],
            "files": entries,
        }

    def commit_publication_batch(
        self,
        *,
        plan: object,
        destinations: dict[tuple[str, str], str | Path],
        receipt_path: str | Path,
        lock_root: str | Path,
        chunk_bytes: int = 1024 * 1024,
        replace: bool = False,
    ) -> dict[str, object]:
        """Atomically write a batch commit marker after a fresh full-file audit.

        The marker is a durable statement that every operator-selected output
        matched the current Drive manifest at audit time. It is written to a
        same-directory temporary file, fsynced, atomically replaced into place,
        and followed by a parent-directory fsync. An incomplete batch never
        receives a commit marker. Consumers should validate the marker and
        re-run reconcile_published_files before relying on files later: the
        marker is not a lease and cannot prevent non-cooperating modification.
        """
        if type(replace) is not bool:
            raise TypeError("replace must be a boolean")
        target = Path(os.path.abspath(Path(receipt_path)))
        if not target.parent.is_dir():
            raise ValueError("batch receipt parent directory must already exist")
        for component in (target, *target.parents):
            if component.is_symlink():
                raise ValueError("batch receipt path contains a symlink component")
        audit = self.reconcile_published_files(
            plan=plan,
            destinations=destinations,
            lock_root=lock_root,
            chunk_bytes=chunk_bytes,
        )
        if not audit["complete"]:
            raise ValueError("cannot commit an incomplete publication batch")
        payload = {
            "schema_version": 1,
            "kind": "drive_verified_publication_batch_commit",
            "plan_sha256": audit["plan_sha256"],
            "committed_files": len(audit["files"]),
            "total_bytes": sum(entry["bytes"] for entry in audit["files"]),
            "reconciliation": audit,
        }
        encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\\n").encode("utf-8")
        temporary = None
        with _locked_transfer_targets(
            lock_root,
            [("__batch_commit__", "receipt", target)],
        ):
            for component in (target, *target.parents):
                if component.is_symlink():
                    raise ValueError("batch receipt path contains a symlink component")
            if target.exists() and not replace:
                raise FileExistsError(target)
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
            flags |= getattr(os, "O_CLOEXEC", 0)
            for attempt in range(10):
                candidate = target.parent / ("." + target.name + "." + hashlib.sha256(
                    (str(os.getpid()) + ":" + str(attempt) + ":" + str(id(encoded))).encode()
                ).hexdigest()[:16] + ".tmp")
                try:
                    fd = os.open(candidate, flags, 0o600)
                    temporary = candidate
                    break
                except FileExistsError:
                    continue
            else:
                raise FileExistsError("could not allocate a unique batch receipt staging file")
            try:
                view = memoryview(encoded)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short write while creating batch commit receipt")
                    view = view[written:]
                os.fsync(fd)
            except Exception:
                os.close(fd)
                try:
                    temporary.unlink()
                except OSError:
                    pass
                raise
            else:
                os.close(fd)
            try:
                if replace:
                    os.replace(temporary, target)
                    temporary = None
                else:
                    # link() publishes without replacing an entry that may
                    # have appeared after the earlier existence check.
                    os.link(temporary, target, follow_symlinks=False)
                    temporary.unlink()
                    temporary = None
                directory_fd = os.open(target.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            finally:
                if temporary is not None:
                    try:
                        temporary.unlink()
                    except OSError:
                        pass
        return payload

    def validate_publication_batch_commit(
        self, *, plan: object, receipt: object
    ) -> dict[str, object]:
        """Validate a persisted batch marker structurally against a live plan.

        This checks schema, plan binding, aggregate counts, and the embedded
        reconciliation receipt. It does not inspect destination bytes; call
        reconcile_published_files for a fresh disk audit.
        """
        resolved = self.validate_transfer_plan(plan)
        if not isinstance(receipt, dict) or set(receipt) != {
            "schema_version", "kind", "plan_sha256", "committed_files",
            "total_bytes", "reconciliation",
        }:
            raise ValueError("batch commit receipt fields do not match schema")
        if receipt["schema_version"] != 1 or receipt["kind"] != "drive_verified_publication_batch_commit":
            raise ValueError("unsupported batch commit receipt schema or kind")
        if receipt["plan_sha256"] != plan["plan_sha256"]:
            raise ValueError("batch commit receipt belongs to a different transfer plan")
        if (type(receipt["committed_files"]) is not int or
            receipt["committed_files"] != len(resolved) or
            type(receipt["total_bytes"]) is not int or
            receipt["total_bytes"] != sum(item.bytes for item in resolved)):
            raise ValueError("batch commit aggregate counts do not match transfer plan")
        entries = self.validate_publication_reconciliation_receipt(
            plan=plan, receipt=receipt["reconciliation"],
        )
        if not all(entry["status"] == "verified" for entry in entries):
            raise ValueError("batch commit receipt contains an unverified file")
        return dict(receipt)

    def verify_publication_batch_snapshot(
        self,
        *,
        plan: object,
        snapshot: object,
        destinations: dict[tuple[str, str], str | Path],
        lock_root: str | Path,
        chunk_bytes: int = 1024 * 1024,
    ) -> dict[str, object]:
        """Revalidate an immutable batch snapshot against current destination bytes.

        The caller supplies the exact destination mapping again. The method
        validates the saved commit record, rejects any destination remapping,
        then performs a fresh bounded SHA-256 audit. It never trusts the saved
        "verified" statuses as evidence of current disk state.
        """
        validated = self.validate_publication_batch_commit(plan=plan, receipt=snapshot)
        saved_entries = validated["reconciliation"]["files"]
        resolved = self.validate_transfer_plan(plan)
        expected_keys = [(item.session, item.name) for item in resolved]
        if not isinstance(destinations, dict) or set(destinations) != set(expected_keys):
            raise ValueError("snapshot destination mapping must exactly match the transfer plan")
        for key, entry in zip(expected_keys, saved_entries):
            value = destinations[key]
            if not isinstance(value, (str, Path)):
                raise TypeError("snapshot destinations must be filesystem paths")
            path = Path(value)
            if not path.is_absolute():
                path = Path.cwd() / path
            canonical = os.path.abspath(path)
            if canonical != entry["destination_path"]:
                raise ValueError("snapshot destination mapping differs from committed snapshot")

        audit = self.reconcile_published_files(
            plan=plan,
            destinations=destinations,
            lock_root=lock_root,
            chunk_bytes=chunk_bytes,
            prior_receipt=validated["reconciliation"],
        )
        return {
            "schema_version": 1,
            "kind": "drive_publication_snapshot_verification",
            "snapshot_plan_sha256": validated["plan_sha256"],
            "matches_snapshot": audit["complete"],
            "reconciliation": audit,
        }

    def compare_publication_snapshots(
        self,
        *,
        older_plan: object,
        older_snapshot: object,
        newer_plan: object,
        newer_snapshot: object,
    ) -> dict[str, object]:
        """Compare two persisted publication snapshots without parsing market data.

        Both receipts are structurally validated against their respective
        operator-selected plans and the current verified Drive inventory.
        The comparison is historical: it compares manifest fingerprints and
        recorded destination paths, but does not read destination files.
        Call verify_publication_batch_snapshot for a fresh live-disk audit.
        """
        older = self.validate_publication_batch_commit(
            plan=older_plan, receipt=older_snapshot,
        )
        newer = self.validate_publication_batch_commit(
            plan=newer_plan, receipt=newer_snapshot,
        )

        def indexed(receipt: dict[str, object]) -> dict[tuple[str, str], dict[str, object]]:
            entries = receipt["reconciliation"]["files"]
            return {
                (entry["session"], entry["name"]): entry
                for entry in entries
            }

        old_files = indexed(older)
        new_files = indexed(newer)
        changes: list[dict[str, object]] = []
        for key in sorted(set(old_files) | set(new_files)):
            previous = old_files.get(key)
            current = new_files.get(key)
            if previous is None:
                status = "added"
            elif current is None:
                status = "removed"
            elif (
                previous["bytes"] != current["bytes"]
                or previous["sha256"] != current["sha256"]
                or previous["destination_path"] != current["destination_path"]
            ):
                status = "changed"
            else:
                status = "unchanged"
            changes.append({
                "session": key[0],
                "name": key[1],
                "status": status,
                "older": None if previous is None else {
                    "bytes": previous["bytes"],
                    "sha256": previous["sha256"],
                    "destination_path": previous["destination_path"],
                },
                "newer": None if current is None else {
                    "bytes": current["bytes"],
                    "sha256": current["sha256"],
                    "destination_path": current["destination_path"],
                },
            })

        counts = {
            status: sum(item["status"] == status for item in changes)
            for status in ("added", "removed", "changed", "unchanged")
        }
        comparison = {
            "schema_version": 1,
            "kind": "drive_publication_snapshot_comparison",
            "older_plan_sha256": older["plan_sha256"],
            "newer_plan_sha256": newer["plan_sha256"],
            "counts": counts,
            "changes": changes,
            "live_files_verified": False,
        }
        canonical = json.dumps(
            comparison, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return {
            **comparison,
            "comparison_sha256": hashlib.sha256(canonical).hexdigest(),
        }

    def validate_publication_snapshot_comparison(
        self,
        *,
        older_plan: object,
        older_snapshot: object,
        newer_plan: object,
        newer_snapshot: object,
        comparison: object,
    ) -> dict[str, object]:
        """Rebuild and validate a saved snapshot comparison against both sources.

        This detects accidental edits and stale/wrong-plan comparisons. It
        does not authenticate who created the receipt or verify live output
        files; use verify_publication_batch_snapshot for that separate check.
        """
        if not isinstance(comparison, dict) or set(comparison) != {
            "schema_version", "kind", "older_plan_sha256", "newer_plan_sha256",
            "counts", "changes", "live_files_verified", "comparison_sha256",
        }:
            raise ValueError("snapshot comparison fields do not match schema")
        if (
            comparison["schema_version"] != 1
            or comparison["kind"] != "drive_publication_snapshot_comparison"
            or comparison["live_files_verified"] is not False
        ):
            raise ValueError("unsupported snapshot comparison schema or state")
        supplied_digest = comparison["comparison_sha256"]
        if not isinstance(supplied_digest, str):
            raise ValueError("snapshot comparison digest must be a string")
        unsigned = {
            key: value for key, value in comparison.items()
            if key != "comparison_sha256"
        }
        canonical = json.dumps(
            unsigned, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        if hashlib.sha256(canonical).hexdigest() != supplied_digest:
            raise ValueError("snapshot comparison digest mismatch")

        expected = self.compare_publication_snapshots(
            older_plan=older_plan,
            older_snapshot=older_snapshot,
            newer_plan=newer_plan,
            newer_snapshot=newer_snapshot,
        )
        if comparison != expected:
            raise ValueError("snapshot comparison does not match its source snapshots")
        return dict(comparison)

    def publish_verified_file(
        self,
        *,
        session: str,
        name: str,
        staged_path: str | Path,
        destination_path: str | Path,
        lock_root: str | Path,
        max_bytes: int,
        replace: bool = False,
        chunk_bytes: int = 1024 * 1024,
    ) -> Path:
        """Atomically publish a staged file only after manifest verification.

        The caller creates and closes staged_path in the destination directory
        and must not modify it during publication. This method checks it against
        the current verified Drive inventory,
        fsyncs it, then atomically renames it into place and fsyncs the parent.
        Existing destinations are preserved unless replace=True. The caller
        owns cleanup of an unpublished staging file.
        """
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        if type(chunk_bytes) is not int or chunk_bytes < 1 or chunk_bytes > max_bytes:
            raise ValueError("chunk_bytes must be positive and no greater than max_bytes")
        if type(replace) is not bool:
            raise TypeError("replace must be a boolean")
        if not isinstance(session, str) or not isinstance(name, str):
            raise TypeError("session and name must be strings")
        if name in {"", ".", "..", "manifest.json"} or "/" in name or "\\" in name:
            raise ValueError("name must be a manifest-listed part filename")
        if self._cache is None:
            raise ValueError("cache lock is unavailable for file publication")

        inventory = self.files
        item = next((entry for entry in inventory
                     if entry.session == session and entry.name == name), None)
        if item is None:
            raise KeyError(f"file is not listed in the verified manifest: {session}/{name}")
        if item.bytes > max_bytes:
            raise ValueError("verified source exceeds caller byte limit")

        staged = Path(staged_path)
        destination = Path(destination_path)
        if staged.absolute() == destination.absolute():
            raise ValueError("staged_path and destination_path must be different")
        if not staged.parent.is_dir() or not destination.parent.is_dir():
            raise ValueError("staging and destination parent directories must already exist")
        if staged.parent.stat().st_dev != destination.parent.stat().st_dev:
            raise ValueError("staging and destination must be on the same filesystem")
        if staged.is_symlink() or destination.is_symlink():
            raise ValueError("staging and destination paths must not be symlinks")

        # Path identity makes concurrent publishers of the same final path
        # coordinate even before that destination exists.
        with _locked_transfer_targets(
            lock_root,
            [
                (session, name, staged.absolute()),
                (session, name, destination.absolute()),
            ],
        ):
            if staged.is_symlink() or not staged.is_file():
                raise ValueError("staged path must be a regular non-symlink file")
            if destination.is_symlink():
                raise ValueError("destination path must not be a symlink")
            if destination.exists() and not replace:
                raise FileExistsError(destination)

            fd = os.open(staged, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
            try:
                before = os.fstat(fd)
                if not stat.S_ISREG(before.st_mode) or before.st_size != item.bytes:
                    raise ValueError("staged file size does not match verified source")
                digest = hashlib.sha256()
                total = 0
                while True:
                    chunk = os.read(fd, chunk_bytes)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_bytes or total > item.bytes:
                        raise ValueError("staged file exceeds verified source size")
                    digest.update(chunk)
                after = os.fstat(fd)
                if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) !=
                    (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) or
                    total != item.bytes or digest.hexdigest() != item.sha256):
                    raise ValueError("staged file checksum or stable metadata verification failed")
                os.fsync(fd)
            finally:
                os.close(fd)

            os.replace(staged, destination)
            directory_fd = os.open(
                destination.parent,
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
            )
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        return destination

    def read_files(
        self,
        *,
        selections: Sequence[tuple[str, str]],
        max_total_bytes: int,
        max_file_bytes: int,
    ) -> tuple[tuple[FetchedFile, bytes], ...]:
        """Read an operator-selected set of verified files as opaque bytes.

        Selection order is preserved. Both per-file and aggregate byte ceilings
        are mandatory and checked against the verified manifest before payloads
        are allocated. Each file is then independently revalidated by
        read_file() immediately before its bytes are returned. No format,
        schema, filtering, or backtest semantics are inferred.
        """
        if type(max_total_bytes) is not int or max_total_bytes < 1:
            raise ValueError("max_total_bytes must be a positive integer")
        if type(max_file_bytes) is not int or max_file_bytes < 1:
            raise ValueError("max_file_bytes must be a positive integer")
        if isinstance(selections, (str, bytes)) or not isinstance(selections, Sequence):
            raise TypeError("selections must be a sequence of (session, filename) pairs")
        requested = tuple(selections)
        if not requested:
            raise ValueError("selections must contain at least one file")
        normalized: list[tuple[str, str]] = []
        seen: set[tuple[str, str]] = set()
        for selection in requested:
            if (not isinstance(selection, (tuple, list)) or len(selection) != 2 or
                not all(isinstance(value, str) for value in selection)):
                raise TypeError("each selection must be a (session, filename) string pair")
            pair = (selection[0], selection[1])
            if pair in seen:
                raise ValueError(f"duplicate file selection: {pair[0]}/{pair[1]}")
            seen.add(pair)
            normalized.append(pair)

        inventory = self.files
        by_key = {(item.session, item.name): item for item in inventory}
        selected: list[FetchedFile] = []
        total = 0
        for session, name in normalized:
            item = by_key.get((session, name))
            if item is None:
                raise KeyError(f"file is not listed in the verified manifest: {session}/{name}")
            if item.bytes > max_file_bytes:
                raise ValueError(
                    f"file exceeds per-file limit: {session}/{name} "
                    f"({item.bytes} bytes > {max_file_bytes} bytes)"
                )
            total += item.bytes
            if total > max_total_bytes:
                raise ValueError(
                    f"selected files exceed aggregate limit: {total} bytes > {max_total_bytes} bytes"
                )
            selected.append(item)

        # Keep the aggregate allocation bounded. read_file() repeats the
        # integrity check for each item at the point of hand-off.
        return tuple(
            (item, self.read_file(
                session=item.session, name=item.name, max_bytes=max_file_bytes
            ))
            for item in selected
        )

    @property
    def files(self) -> tuple[FetchedFile, ...]:
        """Return an inventory verified while holding the cache publication lock."""
        if self._cache is None:
            if not self.fetched_sessions:
                return ()
            raise ValueError("cache lock is unavailable for file inventory verification")
        with self._cache.locked():
            items = []
            for session in self.fetched_sessions:
                if session.path.is_symlink() or not session.path.is_dir():
                    raise ValueError(f"verified session directory is no longer safe: {session.session}")

                manifest_path = session.path / "manifest.json"
                try:
                    fd = os.open(manifest_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
                except OSError as exc:
                    raise ValueError(f"verified session manifest is no longer available: {session.session}") from exc
                try:
                    before = os.fstat(fd)
                    if not stat.S_ISREG(before.st_mode):
                        raise ValueError(f"verified session manifest is not a regular file: {session.session}")
                    # parse_manifest caps manifests at 1 MiB. Enforce the same
                    # bound while reading so a replaced/hostile cache file cannot
                    # cause an unbounded allocation before the parser runs.
                    if before.st_size > 1024 * 1024:
                        raise ValueError(f"verified session manifest is too large: {session.session}")
                    payload = os.read(fd, 1024 * 1024 + 1)
                    after = os.fstat(fd)
                    if (len(payload) != before.st_size or
                        (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) !=
                        (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
                        raise ValueError(f"verified session manifest changed during read: {session.session}")
                    manifest = parse_manifest(payload)
                finally:
                    os.close(fd)

                if manifest.session != session.session:
                    raise ValueError(f"session manifest changed after fetch: {session.session}")

                # A valid checksum for listed parts is not enough if unlisted files
                # can silently enter the hand-off directory. Require an exact,
                # flat inventory: manifest.json plus its declared regular files.
                expected = {"manifest.json", *(part.name for part in manifest.parts)}
                try:
                    entries = list(os.scandir(session.path))
                except OSError as exc:
                    raise ValueError(f"cannot inspect verified session directory: {session.session}") from exc
                actual = {entry.name for entry in entries}
                if actual != expected:
                    unexpected = sorted(actual - expected)
                    missing = sorted(expected - actual)
                    raise ValueError(
                        f"session directory inventory mismatch for {session.session}: "
                        f"unexpected={unexpected}, missing={missing}"
                    )
                for entry in entries:
                    try:
                        if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                            raise ValueError(
                                f"session entry is not a regular file: {session.session}/{entry.name}"
                            )
                    except OSError as exc:
                        raise ValueError(
                            f"cannot safely inspect session entry: {session.session}/{entry.name}"
                        ) from exc

                verify_parts(session.path, manifest)
                for part in manifest.parts:
                    items.append(FetchedFile(
                        session=session.session, name=part.name, bytes=part.bytes,
                        sha256=part.sha256, local_path=session.path / part.name,
                    ))
            return tuple(items)



def resume_sessions_from_receipt(
    receipt: dict[str, object],
    *,
    discovered_sessions: Sequence[str],
) -> tuple[str, ...]:
    """Validate a saved fetch receipt against the current Drive inventory.

    Returns only the receipt's explicit pending dates. This is consistency
    validation, not a digital signature: callers must keep receipts in a
    trusted location and the current Drive inventory remains authoritative.
    """
    if not isinstance(receipt, dict):
        raise TypeError("receipt must be a mapping")
    if receipt.get("schema_version") != 1 or receipt.get("kind") != "drive_historical_data_fetch":
        raise ValueError("unsupported historical-data fetch receipt")

    def dates(value: object, field_name: str) -> tuple[str, ...]:
        if not isinstance(value, (list, tuple)) or isinstance(value, (str, bytes)):
            raise ValueError(f"receipt {field_name} must be a date list")
        normalized = tuple(value)
        for item in normalized:
            if (not isinstance(item, str) or len(item) != 10 or
                date.fromisoformat(item).isoformat() != item):
                raise ValueError(f"receipt {field_name} contains an invalid ISO date")
        if len(set(normalized)) != len(normalized):
            raise ValueError(f"receipt {field_name} contains duplicate dates")
        return normalized

    prior_discovered = set(dates(receipt.get("discovered_sessions"), "discovered_sessions"))
    pending = dates(receipt.get("pending_sessions"), "pending_sessions")
    current = set(dates(list(discovered_sessions), "current discovered_sessions"))
    if not set(pending).issubset(prior_discovered):
        raise ValueError("receipt pending dates were not in its discovered inventory")
    missing_now = sorted(set(pending) - current)
    if missing_now:
        raise ValueError(f"receipt pending dates are no longer present in Drive: {missing_now}")

    progress = receipt.get("session_progress")
    if not isinstance(progress, list):
        raise ValueError("receipt session_progress must be a list")
    progress_by_date: dict[str, str] = {}
    for item in progress:
        if not isinstance(item, dict):
            raise ValueError("receipt session_progress contains an invalid entry")
        session = dates([item.get("session")], "session_progress")[0]
        status = item.get("status")
        if status not in {"verified", "failed", "pending", "unavailable"}:
            raise ValueError(f"receipt has an unknown session status: {status!r}")
        if session in progress_by_date:
            raise ValueError("receipt session_progress contains duplicate dates")
        progress_by_date[session] = status

    pending_set = set(pending)
    resumable_states = {session for session, status in progress_by_date.items()
                        if status in {"failed", "pending"}}
    if pending_set != resumable_states:
        raise ValueError("receipt pending_sessions do not match its progress ledger")
    if pending_set & {session for session, status in progress_by_date.items()
                      if status in {"verified", "unavailable"}}:
        raise ValueError("receipt attempts to resume a verified or unavailable date")
    return pending

def fetch_drive_historical_data(
    *,
    cache_root: str | Path,
    guard: Callable[[], bool],
    instrument: str = "NIFTY",
    start: str | None = None,
    end: str | None = None,
    sessions: Sequence[str] | None = None,
    batch_size: int | None = None,
    remote: str = "gdrive",
    archive: str = "AlgoTrading-Historical",
    inventory_runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
    fetcher: DriveReplayFetcher | None = None,
) -> DriveDataFetchResult:
    """Fetch and verify Drive data for the requested instrument/date range.

    start/end are inclusive archive-session dates. Alternatively, sessions
    accepts an explicit list of exact ISO archive dates. The function only returns
    verified cache locations and per-session integrity metadata. It does not
    select scanners, build conditions, calculate indicators, replay alerts,
    count signals, or execute any predefined backtest.
    """
    if not callable(guard):
        raise TypeError("backup-idle guard required")
    if batch_size is not None and (type(batch_size) is not int or batch_size < 1):
        raise ValueError("batch_size must be a positive integer")
    if not isinstance(instrument, str) or not _INSTRUMENT.fullmatch(instrument):
        raise ValueError("invalid instrument identifier")
    if sessions is not None:
        if start is not None or end is not None:
            raise ValueError("use either sessions or the start/end date range, not both")
        if isinstance(sessions, (str, bytes)):
            raise ValueError("sessions must be a sequence of ISO date strings")
        requested = tuple(sessions)
        if not requested:
            raise ValueError("sessions must contain at least one date")
        for value in requested:
            if (not isinstance(value, str) or len(value) != 10 or
                date.fromisoformat(value).isoformat() != value):
                raise ValueError(f"invalid session date: {value!r}")
        if len(set(requested)) != len(requested):
            raise ValueError("sessions must not contain duplicate dates")
    else:
        requested = None

    inventory = discover_drive_sessions(
        remote=remote, archive=archive, runner=inventory_runner,
    )
    discovered = tuple(sorted({item.session for item in inventory}))
    if not inventory:
        missing = tuple((day, "drive: requested session not discovered") for day in (requested or ()))
        empty = PreparationReport((), missing, None)
        message = "requested Drive sessions were not discovered" if requested is not None else "no Drive session folders discovered"
        return DriveDataFetchResult(instrument, (), empty, message)

    missing = ()
    if requested is not None:
        requested_set = set(requested)
        discovered_set = set(discovered)
        missing = tuple(
            (day, "drive: requested session not discovered")
            for day in requested if day not in discovered_set
        )
        inventory = tuple(item for item in inventory if item.session in requested_set)

    # Batch selection is deterministic (oldest discovered session first).
    # The receipt's pending_sessions is the durable continuation cursor: callers
    # may persist it wherever they keep their run metadata and pass it as the
    # next invocation's explicit sessions list.
    lower = date.fromisoformat(start) if start is not None else None
    upper = date.fromisoformat(end) if end is not None else None
    if lower is not None and upper is not None and lower > upper:
        raise ValueError("start is after end")
    candidate_sessions = tuple(sorted({
        item.session for item in inventory
        if (lower is None or date.fromisoformat(item.session) >= lower)
        and (upper is None or date.fromisoformat(item.session) <= upper)
    }))
    selected_sessions = candidate_sessions if batch_size is None else candidate_sessions[:batch_size]
    selected_set = set(selected_sessions)
    batch_inventory = tuple(item for item in inventory if item.session in selected_set)

    cache = VerifiedReplayCache(cache_root)
    drive_fetcher = fetcher or DriveReplayFetcher(remote=remote, archive=archive)

    def resolve(session: str, source: str):
        if source != "drive":
            raise ValueError("Drive data fetch received a non-Drive source")
        return resolve_drive_session(
            cache, session=session, instrument=instrument,
            guard=guard, fetcher=drive_fetcher,
        )

    # Fetch every selected session so the caller receives a complete gap
    # report rather than stopping at the first failed archive date.
    preparation = prepare_historical_replay(
        batch_inventory, resolve=resolve, guard=guard,
        stop_on_error=False,
    )
    if missing:
        preparation = PreparationReport(
            preparation.ready, preparation.failed + missing,
            preparation.latest_verified,
        )
    error = None
    if not preparation.ready and not preparation.failed:
        error = "no discovered sessions matched the requested selection"
    elif preparation.failed:
        error = "one or more requested sessions could not be fetched and verified"
    ready_sessions = {item.session for item in preparation.ready}
    pending_sessions = tuple(
        session for session in candidate_sessions if session not in ready_sessions
    )
    return DriveDataFetchResult(
        instrument=instrument,
        discovered_sessions=discovered,
        preparation=preparation,
        error=error,
        pending_sessions=pending_sessions,
        _cache=cache,
    )
