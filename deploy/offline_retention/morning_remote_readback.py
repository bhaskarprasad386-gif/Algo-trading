"""Read-only, bounded remote archive component readback.

The caller supplies a trusted expected SHA-256 and uncompressed byte size.
No remote write, deletion, SQLite mutation, or service restart is performed.
"""
import gzip
import hashlib
import re
import subprocess
import time

MAX_BYTES = 16 * 1024**3
REMOTE_PREFIX = "gdrive:AlgoTrading-Historical/physical-snapshots-"

def readback_component(key, expected_size, expected_sha256, *, compression="gz",
                       rclone="/usr/bin/rclone", config="/var/lib/algo-drive-archive/rclone.conf",
                       timeout=180):
    if not isinstance(key, str) or not key.startswith(REMOTE_PREFIX) or any(x in key for x in ("\n", "\r", "\x00")):
        return {"ok": False, "reason": "UNTRUSTED_REMOTE_KEY"}
    if type(expected_size) is not int or not 0 < expected_size <= MAX_BYTES:
        return {"ok": False, "reason": "INVALID_SIZE"}
    if not isinstance(expected_sha256, str) or not re.fullmatch("[0-9a-f]{64}", expected_sha256):
        return {"ok": False, "reason": "INVALID_SHA256"}
    if compression not in ("gz",):
        return {"ok": False, "reason": "UNSUPPORTED_COMPRESSION"}
    cmd = [rclone, "--config", config, "--timeout", "60s", "--retries", "1", "cat", key]
    proc = None
    deadline = time.monotonic() + timeout
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        digest = hashlib.sha256()
        size = 0
        with gzip.GzipFile(fileobj=proc.stdout) as stream:
            while True:
                if time.monotonic() > deadline:
                    raise ValueError("READBACK_TIMEOUT")
                chunk = stream.read(min(1024 * 1024, expected_size - size + 1))
                if not chunk:
                    break
                size += len(chunk)
                if size > expected_size:
                    raise ValueError("READBACK_OVERSIZED")
                digest.update(chunk)
        if proc.wait(timeout=max(0.01, deadline - time.monotonic())) != 0:
            raise ValueError("RCLONE_READBACK_FAILED")
        if size != expected_size or digest.hexdigest() != expected_sha256:
            raise ValueError("READBACK_MISMATCH")
        return {"ok": True, "bytes": size, "sha256": digest.hexdigest()}
    except (OSError, EOFError, ValueError, subprocess.TimeoutExpired, gzip.BadGzipFile) as exc:
        return {"ok": False, "reason": str(exc)}
    finally:
        if proc is not None:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
