"""Read-only, bounded remote archive component readback.

The caller supplies a trusted expected SHA-256 and uncompressed byte size.
No remote write, deletion, SQLite mutation, or service restart is performed.
"""
import gzip
import os
import signal
import zlib
import math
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
                       timeout=180, sink=None):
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
    if (type(timeout) not in (int, float) or not math.isfinite(timeout)
            or not 0 < timeout <= 3600):
        return {"ok": False, "reason": "INVALID_TIMEOUT"}
    cmd = [rclone, "--config", config, "--timeout", "60s", "--retries", "1", "cat", key]
    # Production uses the same dedicated account as the snapshot uploader.
    if rclone == "/usr/bin/rclone":
        cmd = ["/usr/bin/setpriv", "--reuid=algo-archive", "--regid=algo-archive",
               "--clear-groups"] + cmd

    proc = decoder = watchdog = None
    timed_out = threading.Event()
    deadline = time.monotonic() + timeout
    success = False

    def kill_group(child):
        if child is not None:
            # Kill the whole session even if a child inherited its stdout pipe.
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def expire():
        timed_out.set()
        kill_group(proc)
        kill_group(decoder)

    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                start_new_session=True)
        if compression == "zst":
            decoder = subprocess.Popen(
                ["/usr/bin/zstd", "-q", "-d", "-c", "-M32MB"], stdin=proc.stdout,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
            proc.stdout.close()
            stream = decoder.stdout
        else:
            stream = gzip.GzipFile(fileobj=proc.stdout)

        # Start only once both process references are visible to the watchdog.
        watchdog = threading.Timer(max(0, deadline - time.monotonic()), expire)
        watchdog.daemon = True
        watchdog.start()
        digest = hashlib.sha256()
        size = 0
        with stream:
            while True:
                if timed_out.is_set() or time.monotonic() >= deadline:
                    raise ValueError("READBACK_TIMEOUT")
                chunk = stream.read(min(1024 * 1024, expected_size - size + 1))
                if not chunk:
                    break
                size += len(chunk)
                if size > expected_size:
                    raise ValueError("READBACK_OVERSIZED")
                digest.update(chunk)
                # Only use a private staging sink. Data remains untrusted
                # until the decoder, transport, length and digest all pass.
                if sink is not None and sink.write(chunk) != len(chunk):
                    raise ValueError("SHORT_STAGING_WRITE")
        if decoder is not None and decoder.wait(timeout=max(0.001, deadline - time.monotonic())) != 0:
            raise ValueError("ZSTD_DECODE_FAILED")
        code = proc.wait(timeout=max(0.001, deadline - time.monotonic()))
        if timed_out.is_set() or time.monotonic() >= deadline:
            raise ValueError("READBACK_TIMEOUT")
        if code != 0:
            raise ValueError("RCLONE_READBACK_FAILED")
        if size != expected_size or digest.hexdigest() != expected_sha256:
            raise ValueError("READBACK_MISMATCH")
        success = True
        return {"ok": True, "bytes": size, "sha256": digest.hexdigest()}
    except (OSError, EOFError, ValueError, subprocess.TimeoutExpired, zlib.error) as exc:
        return {"ok": False, "reason": "READBACK_TIMEOUT" if
                timed_out.is_set() or isinstance(exc, subprocess.TimeoutExpired) else str(exc)}
    finally:
        if watchdog is not None:
            watchdog.cancel()
            watchdog.join()
        if not success:
            kill_group(proc)
            kill_group(decoder)
        for child in (decoder, proc):
            if child is not None:
                if child.stdout is not None:
                    child.stdout.close()
                child.wait()
