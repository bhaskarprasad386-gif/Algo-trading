"""Bind a read-only production physical receipt to the *current* local bytes.

A successful result is archive evidence only, not permission to retire a file.
No SQLite mutation, temporary full-size restore, upload or deletion is performed.
"""
from contextlib import closing
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import stat
import subprocess
import threading
import time

EVIDENCE = Path("/var/lib/algo-drive-snapshot/evidence.sqlite3")
PREFIX = "gdrive:AlgoTrading-Historical/physical-snapshots-v"
SHARD = re.compile(r"shared_index_observations_\d{4}_\d{2}_\d{2}\.sqlite3")
MAX_MANIFEST = 64 * 1024


def _load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


adapt = _load("morning_production_adapter").adapt_production_manifest
restore = _load("morning_full_restore")
readback_component = restore.readback_component


def _id(st):
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
        raise ValueError("UNSAFE_PHYSICAL_COMPONENT")
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def physical_identity(path):
    result = {}
    for suffix in ("", "-wal", "-journal"):
        try:
            identity = _id(Path(str(path) + suffix).lstat())
        except FileNotFoundError:
            if not suffix:
                raise
            continue
        if suffix == "-journal":
            raise ValueError("ROLLBACK_JOURNAL_PRESENT")
        result[suffix] = identity
    if result[""][2] <= 0:
        raise ValueError("EMPTY_MAIN_COMPONENT")
    return result


def _read_manifest(key, timeout, *, rclone="/usr/bin/rclone"):
    cmd = [rclone, "--config", "/var/lib/algo-drive-archive/rclone.conf",
           "--timeout", "60s", "--retries", "1", "cat", key]
    if rclone == "/usr/bin/rclone":
        cmd = ["/usr/bin/setpriv", "--reuid=algo-archive", "--regid=algo-archive",
               "--clear-groups"] + cmd
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            start_new_session=True)
    expired = threading.Event()

    def kill():
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def expire():
        expired.set()
        kill()

    deadline = time.monotonic() + timeout
    timer = threading.Timer(timeout, expire)
    timer.daemon = True
    timer.start()
    complete = False
    try:
        with proc.stdout as stream:
            content = stream.read(MAX_MANIFEST + 1)
        if len(content) > MAX_MANIFEST:
            raise ValueError("MANIFEST_OVERSIZED")
        if proc.wait(timeout=max(0.001, deadline - time.monotonic())):
            raise ValueError("MANIFEST_REMOTE_FAILURE")
        if expired.is_set() or time.monotonic() >= deadline:
            raise ValueError("EVIDENCE_TIMEOUT")
        complete = True
        return content
    finally:
        timer.cancel()
        timer.join()
        if not complete:
            kill()
        proc.wait()


def _no_sidecars(path):
    if any(os.path.lexists(str(path) + x) for x in ("-wal", "-shm", "-journal")):
        raise ValueError("EVIDENCE_SIDECAR_PRESENT")


def _json_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("DUPLICATE_MANIFEST_KEY")
        result[key] = value
    return result


def verify_physical_evidence(path, evidence=EVIDENCE, *,
                             manifest_reader=_read_manifest, reader=readback_component,
                             timeout=900, expected_rows=None):
    """Require an exact producer stamp, manifest, local hash and remote readback."""
    try:
        path, evidence = Path(path), Path(evidence)
        if not SHARD.fullmatch(path.name):
            raise ValueError("INVALID_SHARD_NAME")
        if type(timeout) is not int or not 0 < timeout <= 1800:
            raise ValueError("INVALID_EVIDENCE_TIMEOUT")
        deadline = time.monotonic() + timeout

        def remaining():
            seconds = deadline - time.monotonic()
            if seconds <= 0:
                raise ValueError("EVIDENCE_TIMEOUT")
            return seconds

        stamp = physical_identity(path)
        _no_sidecars(evidence)
        evidence_identity = _id(evidence.lstat())
        with closing(sqlite3.connect(evidence.absolute().as_uri() + "?mode=ro&immutable=1", uri=True, timeout=.2)) as db:
            db.execute("pragma query_only=on")
            db.execute("pragma trusted_schema=off")
            row = db.execute("select records,manifest from physical_copies where name=? and stamp=?",
                             (path.name, json.dumps(stamp, sort_keys=True))).fetchone()
        _no_sidecars(evidence)
        if _id(evidence.lstat()) != evidence_identity:
            raise ValueError("EVIDENCE_CHANGED")
        if row is None:
            raise ValueError("NO_EXACT_PHYSICAL_RECEIPT")
        records, key = row
        if type(records) is not int or records <= 0 or (expected_rows is not None and records != expected_rows):
            raise ValueError("RECEIPT_RECORD_COUNT_MISMATCH")
        pattern = re.escape(PREFIX) + r"([12])/" + re.escape(path.name) + r"/[0-9a-f]{32}/manifest\.json"
        match = re.fullmatch(pattern, key) if isinstance(key, str) else None
        if match is None:
            raise ValueError("UNTRUSTED_MANIFEST_KEY")
        raw = manifest_reader(key, min(60, remaining()))
        if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_MANIFEST:
            raise ValueError("INVALID_MANIFEST_SIZE")
        manifest = json.loads(raw.decode("utf-8"), object_pairs_hook=_json_pairs)
        if not isinstance(manifest, dict) or manifest.get("format") != "sqlite-physical-v" + match[1]:
            raise ValueError("MANIFEST_VERSION_MISMATCH")
        if type(manifest.get("records")) is not int or manifest["records"] != records:
            raise ValueError("MANIFEST_RECORD_COUNT_MISMATCH")
        suffixes = [suffix for suffix, identity in stamp.items() if identity[2] > 0]
        adapted = adapt(path, manifest, suffixes)
        if not adapted["ok"]:
            raise ValueError(adapted["reason"])
        receipt = adapted["receipt"]
        for suffix, entry in receipt["components"].items():
            if entry["remote"].rsplit("/", 1)[0] != key.rsplit("/", 1)[0]:
                raise ValueError("MANIFEST_COMPONENT_PARENT_MISMATCH")
            if entry["bytes"] != stamp[suffix][2]:
                raise ValueError("LOCAL_COMPONENT_SIZE_MISMATCH")
            filename = Path(str(path) + suffix)
            fd = os.open(filename, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                if _id(os.fstat(stream.fileno())) != stamp[suffix]:
                    raise ValueError("LOCAL_COMPONENT_CHANGED")
                digest = hashlib.sha256()
                while True:
                    remaining()
                    chunk = stream.read(1024 * 1024)
                    if not chunk:
                        break
                    digest.update(chunk)
                if _id(os.fstat(stream.fileno())) != stamp[suffix]:
                    raise ValueError("LOCAL_COMPONENT_CHANGED")
            if digest.hexdigest() != entry["sha256"]:
                raise ValueError("LOCAL_COMPONENT_HASH_MISMATCH")
        if physical_identity(path) != stamp:
            raise ValueError("LOCAL_COMPONENT_CHANGED")

        def bounded_reader(key, size, digest, **kwargs):
            return reader(key, size, digest, timeout=remaining(), **kwargs)

        verified = restore.verify_receipt(path, receipt, reader=bounded_reader)
        if not verified["ok"]:
            raise ValueError(verified["reason"])
        remaining()
        _no_sidecars(evidence)
        if _id(evidence.lstat()) != evidence_identity or physical_identity(path) != stamp:
            raise ValueError("SOURCE_OR_EVIDENCE_CHANGED")
        return {"ok": True, "records": records, "manifest": key, "stamp": stamp,
                "verified": verified["verified"], "deletion_authorized": False}
    except (OSError, ValueError, TypeError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
        return {"ok": False, "reason": str(exc), "deletion_authorized": False}
