"""Explicit Drive publication and verified range reads. Local receipts are trusted state."""
from collections import OrderedDict
from contextlib import contextmanager
from datetime import date
import hashlib
import io
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import tempfile
import time

from .drive_catalog_refresh import _idle
from .drive_stream_verify import _child, VerificationError
from .journal_parquet import COLUMNS, _select

ROOT = "gdrive:AlgoTrading-Historical/journal-parquet-v1"
BLOCK = 4 * 1024**2
CACHE_BLOCKS = 4
MAX_BYTES = 32 * 1024**3


def _remote(r):
    day = r["session"]
    if (date.fromisoformat(day).isoformat() != day
            or not all(re.fullmatch("[a-f0-9]{64}", r[k]) for k in ("sha256", "manifest_sha256"))
            or type(r["bytes"]) is not int or not 0 < r["bytes"] <= MAX_BYTES
            or type(r["records"]) is not int or r["records"] <= 0):
        raise ValueError("invalid partition receipt")
    return f"{ROOT}/{day}/{r['manifest_sha256']}/{r['sha256']}.parquet"


class DriveTimeout(TimeoutError):
    """The remote transport deadline expired."""


class TransferFailed(VerificationError):
    """Transport failure, distinct from evidence of corrupted bytes."""

    def __init__(self, operation, code):
        self.code = code
        super().__init__(f"rclone {operation} failed ({code})")


class RangeIntegrityError(VerificationError):
    """Returned range failed its pinned size or digest check."""


def _transfer(cmd, guard, deadline, consume=None, *, allow_missing=False):
    """Drain stdout without buffering the entire remote object."""
    def check():
        _idle(guard)
        if time.monotonic() >= deadline:
            raise DriveTimeout("Drive transfer deadline exceeded")

    check()
    with _child(cmd) as child, selectors.DefaultSelector() as selector:
        selector.register(child.stdout, selectors.EVENT_READ)
        next_check = 0
        while True:
            if time.monotonic() >= next_check:
                check()
                next_check = time.monotonic() + 0.5
            if not selector.select(0.5):
                continue
            chunk = os.read(child.stdout.fileno(), 256 * 1024)
            if not chunk:
                break
            if consume:
                consume(chunk)
        while child.poll() is None:
            check()
            try:
                child.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                continue
        if allow_missing and child.returncode in (3, 4):
            check()
            return False
        if child.returncode:
            raise TransferFailed(cmd[1], child.returncode)
    check()
    return True


def publish_partition(state_dir, receipt, guard, deadline):
    """Publish a freshly exported private file. Commit only after full remote readback."""
    remote = _remote(receipt)
    path = Path(receipt["path"])
    if path.is_symlink() or not path.is_file() or path.stat().st_size != receipt["bytes"]:
        raise VerificationError("invalid export")
    _transfer(["rclone", "copyto", str(path.resolve()), remote, "--immutable",
               "--checksum", "--retries", "1"], guard, deadline)
    digest = hashlib.sha256()
    blocks = []
    pending = bytearray()
    total = 0

    def consume(chunk):
        nonlocal total
        total += len(chunk)
        if total > receipt["bytes"]:
            raise VerificationError("oversized remote partition")
        digest.update(chunk)
        pending.extend(chunk)
        if len(pending) >= BLOCK:
            blocks.append(hashlib.sha256(pending[:BLOCK]).hexdigest())
            del pending[:BLOCK]

    _transfer(["rclone", "cat", remote, "--retries", "1"], guard, deadline, consume)
    if total != receipt["bytes"] or digest.hexdigest() != receipt["sha256"]:
        raise VerificationError("remote Parquet readback mismatch")
    if pending:
        blocks.append(hashlib.sha256(pending).hexdigest())
    result = {k: receipt[k] for k in ("session", "records", "sha256", "bytes", "manifest_sha256")}
    if "core_minutes" in receipt:
        result["core_minutes"] = receipt["core_minutes"]
    result.update(blocks=blocks, block_size=BLOCK, remote=remote, readback_verified=True,
                  replay_qualified=False)
    # The content-addressed blob remains uncommitted until its marker is verified.
    marker = remote.removesuffix(".parquet") + ".manifest.json"
    encoded = json.dumps(result, sort_keys=True, separators=(",", ":")).encode()
    if len(encoded) > 1024**2:
        raise VerificationError("oversized publication marker")
    with tempfile.TemporaryDirectory(dir=state_dir) as scratch:
        local = Path(scratch).resolve() / "manifest.json"
        local.write_bytes(encoded)
        _transfer(["rclone", "copyto", str(local), marker, "--immutable", "--checksum",
                   "--retries", "1"], guard, deadline)
        check = bytearray()
        _transfer(["rclone", "cat", marker, "--count", str(len(encoded)+1),
                   "--retries", "1"], guard, deadline, check.extend)
        if check != encoded:
            raise VerificationError("publication marker mismatch")
    return _commit_receipt(state_dir, result, guard)


def _commit_receipt(state_dir, result, guard):
    folder = Path(state_dir) / "parquet-receipts-v1" / result["session"]
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / (result["sha256"] + ".json")
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        temp = Path(tmp) / "receipt"
        with temp.open("x") as out:
            json.dump(result, out, sort_keys=True)
            out.flush()
            os.fsync(out.fileno())
        _idle(guard)
        os.replace(temp, target)
        descriptor = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    return result


def _receipt(state_dir, day, pin):
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("invalid session")
    folder = Path(state_dir) / "parquet-receipts-v1" / day
    if pin is not None and not re.fullmatch("[a-f0-9]{64}", pin):
        raise ValueError("invalid partition pin")
    paths = list(folder.glob("*.json")) if pin is None else [folder / (pin + ".json")]
    if len(paths) != 1 or not paths[0].is_file():
        raise VerificationError(f"{day} missing or ambiguous partition, pin exact SHA-256")
    path = paths[0]
    if path.is_symlink() or path.stat().st_size > 1024**2:
        raise VerificationError("invalid receipt file")
    r = json.loads(path.read_bytes())
    if (_remote(r) != r["remote"] or r["session"] != day or r["sha256"] != path.stem
            or r["readback_verified"] is not True or r["block_size"] != BLOCK
            or not isinstance(r["blocks"], list)
            or len(r["blocks"]) != (r["bytes"] + BLOCK - 1) // BLOCK
            or not all(re.fullmatch("[a-f0-9]{64}", h) for h in r["blocks"])):
        raise VerificationError("inconsistent receipt")
    return r


class _Ranges(io.RawIOBase):
    """Seekable Arrow input. Only deliver blocks checked against the readback index."""
    def __init__(self, receipt, guard):
        super().__init__()
        self.r = receipt
        self.guard = guard
        self.pos = 0
        self.cache = OrderedDict()

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=0):
        pos = {0: 0, 1: self.pos, 2: self.r["bytes"]}[whence] + offset
        if pos < 0:
            raise ValueError("negative seek")
        self.pos = pos
        return pos

    def _block(self, i):
        if i in self.cache:
            self.cache.move_to_end(i)
            return self.cache[i]
        offset = i * BLOCK
        length = min(BLOCK, self.r["bytes"] - offset)
        buf = bytearray()

        def append(chunk):
            if len(buf) + len(chunk) > length:
                raise RangeIntegrityError("range overflow")
            buf.extend(chunk)

        _transfer(["rclone", "cat", self.r["remote"], "--offset", str(offset),
                   "--count", str(length), "--retries", "1"], self.guard,
                  time.monotonic() + 180, append)
        if len(buf) != length or hashlib.sha256(buf).hexdigest() != self.r["blocks"][i]:
            raise RangeIntegrityError("range integrity failure")
        if len(self.cache) >= CACHE_BLOCKS:
            self.cache.popitem(last=False)
        self.cache[i] = buf
        return buf

    def readinto(self, dest):
        _idle(self.guard)
        count = 0
        while count < len(dest) and self.pos < self.r["bytes"]:
            i, offset = divmod(self.pos, BLOCK)
            block = self._block(i)
            size = min(len(dest) - count, len(block) - offset)
            dest[count:count+size] = memoryview(block)[offset:offset+size]
            count += size
            self.pos += size
        return count

    def close(self):
        self.cache.clear()
        super().close()


def read_drive_batches(state_dir, *, sessions, guard, start_ns, end_ns,
                       instruments=None, columns=COLUMNS, pins=None):
    """Read explicit dates sequentially. Pins are Parquet SHA-256s, not snapshot IDs."""
    if isinstance(sessions, str) or not 1 <= len(sessions) <= 366:
        raise ValueError("expected 1 to 366 dates")
    pins = {} if pins is None else pins
    if set(pins) - set(sessions):
        raise ValueError("pin outside request")
    _idle(guard)
    plan = {}
    for day in sorted(set(sessions)):
        plan[day] = _receipt(state_dir, day, pins.get(day))["sha256"]
    for day, digest in plan.items():
        _idle(guard)
        receipt = _receipt(state_dir, day, digest)
        with _Ranges(receipt, guard) as stream:
            yield from _select(stream, receipt, guard, start_ns, end_ns, instruments, columns)


@contextmanager
def publication_lock(state_dir):
    """Serialize publishers sharing this private research directory on Linux."""
    import fcntl
    path = Path(state_dir) / ".parquet-publisher.lock"
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), "r+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise VerificationError("another Parquet publisher is running") from exc
        yield


def resume_partition(state_dir, snapshot, manifest_hash, guard, deadline):
    """Reuse only the exact immutable input after checking the remote derivative."""
    day = snapshot.session
    folder = Path(state_dir) / "parquet-receipts-v1" / day
    matched = []
    for path in folder.glob("*.json"):
        r = _receipt(state_dir, day, path.stem)
        if r["manifest_sha256"] == manifest_hash:
            if r["records"] != snapshot.records:
                raise VerificationError("receipt count mismatch")
            matched.append(r)
    if not matched:
        return None
    if len(matched) != 1:
        raise VerificationError("ambiguous published derivatives")
    receipt = matched[0]
    data = bytearray()

    def collect(chunk):
        if len(data) + len(chunk) > 65536:
            raise VerificationError("oversized partition metadata")
        data.extend(chunk)

    exists = _transfer(["rclone", "lsjson", "--stat", "--hash", "--retries", "1",
                        receipt["remote"]], guard, deadline, collect, allow_missing=True)
    if not exists:
        return None
    info = json.loads(data)
    if info.get("IsDir") is not False or info.get("Size") != receipt["bytes"]:
        raise VerificationError("published object size mismatch")
    remote_hash = (info.get("Hashes") or {}).get("sha256")
    if remote_hash:
        if remote_hash != receipt["sha256"]:
            raise VerificationError("published object checksum mismatch")
        method = "REMOTE_SHA256"
    else:
        # Some Drive/rclone versions expose no SHA-256. Never trust size alone.
        digest = hashlib.sha256()
        seen = 0

        def update(chunk):
            nonlocal seen
            seen += len(chunk)
            if seen > receipt["bytes"]:
                raise VerificationError("oversized published object")
            digest.update(chunk)

        _transfer(["rclone", "cat", receipt["remote"], "--retries", "1"],
                  guard, deadline, update)
        if seen != receipt["bytes"] or digest.hexdigest() != receipt["sha256"]:
            raise VerificationError("published object readback mismatch")
        method = "STREAM_SHA256"
    receipt.pop("blocks")
    receipt["resume_check"] = method
    return receipt
