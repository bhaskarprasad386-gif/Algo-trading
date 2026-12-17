"""Read-only, bounded remote archive component readback.

The caller supplies a trusted expected SHA-256 and uncompressed byte size.
No remote write, deletion, SQLite mutation, or service restart is performed.
"""
import gzip
import hashlib
import re
import subprocess
import time
import threading
from urllib.parse import unquote

MAX_BYTES = 16 * 1024**3
REMOTE_PREFIX = "gdrive:AlgoTrading-Historical/physical-snapshots-v1/"
ZSTD_PREFIX = "gdrive:AlgoTrading-Historical/physical-snapshots-v2/"

def readback_component(key, expected_size, expected_sha256, *, compression="gz",
                       rclone="/usr/bin/rclone", config="/var/lib/algo-drive-archive/rclone.conf",
                       timeout=180):
    prefix = REMOTE_PREFIX if compression == "gz" else ZSTD_PREFIX if compression == "zst" else None
    if prefix is None:
        return {"ok": False, "reason": "UNSUPPORTED_COMPRESSION"}
    if (not isinstance(key, str) or not key.startswith(prefix)
            or any(x in key for x in ("\n", "\r", "\x00", "\\"))
            or "%" in key or any(segment in ("", ".", "..") for segment in unquote(key[len(prefix):]).split("/"))
            or not key.endswith("." + compression)):
        return {"ok": False, "reason": "UNTRUSTED_REMOTE_KEY"}
    if type(expected_size) is not int or not 0 < expected_size <= MAX_BYTES:
        return {"ok": False, "reason": "INVALID_SIZE"}
    if not isinstance(expected_sha256, str) or not re.fullmatch("[0-9a-f]{64}", expected_sha256):
        return {"ok": False, "reason": "INVALID_SHA256"}
    cmd = [rclone, "--config", config, "--timeout", "60s", "--retries", "1", "cat", key]
    if not isinstance(timeout, (int, float)) or not 0 < timeout <= 3600:
        return {"ok": False, "reason": "INVALID_TIMEOUT"}
    proc = None
    decoder = None
    watchdog = None
    timed_out = threading.Event()
    deadline = time.monotonic() + timeout
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        def expire():
            timed_out.set()
            if proc.poll() is None:
                proc.kill()
            if decoder is not None and decoder.poll() is None:
                decoder.kill()
        watchdog = threading.Timer(timeout, expire)
        watchdog.daemon = True
        watchdog.start()
        digest = hashlib.sha256()
        size = 0
        if compression == "zst":
            decoder = subprocess.Popen(["/usr/bin/zstd", "-q", "-d", "-c", "-M32MB"],
                                       stdin=proc.stdout, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            proc.stdout.close()
            stream = decoder.stdout
        else:
            stream = gzip.GzipFile(fileobj=proc.stdout)
        with stream:
            while True:
                if timed_out.is_set() or time.monotonic() > deadline:
                    raise ValueError("READBACK_TIMEOUT")
                chunk = stream.read(min(1024 * 1024, expected_size - size + 1))
                if not chunk:
                    break
                size += len(chunk)
                if size > expected_size:
                    raise ValueError("READBACK_OVERSIZED")
                digest.update(chunk)
        if decoder is not None and decoder.wait(timeout=max(0.01, deadline - time.monotonic())) != 0:
            raise ValueError("ZSTD_DECODE_FAILED")
        code = proc.wait(timeout=max(0.01, deadline - time.monotonic()))
        if timed_out.is_set():
            raise ValueError("READBACK_TIMEOUT")
        if code != 0:
            raise ValueError("RCLONE_READBACK_FAILED")
        if size != expected_size or digest.hexdigest() != expected_sha256:
            raise ValueError("READBACK_MISMATCH")
        return {"ok": True, "bytes": size, "sha256": digest.hexdigest()}
    except (OSError, EOFError, ValueError, subprocess.TimeoutExpired, gzip.BadGzipFile) as exc:
        return {"ok": False, "reason": "READBACK_TIMEOUT" if timed_out.is_set() else str(exc)}
    finally:
        if watchdog is not None:
            watchdog.cancel()
        if decoder is not None:
            if decoder.poll() is None:
                decoder.kill()
            decoder.wait()
        if proc is not None:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
