"""Off-market transfer of already sealed artifacts via a configured rclone Drive remote.

No live database access, source deletion, broker calls or credential provisioning.
"""
from pathlib import Path
import hashlib
import os
import re
import subprocess
import tempfile
from datetime import datetime, time
from zoneinfo import ZoneInfo

def _guard():
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    if now.weekday() < 5 and time(8, 30) <= now.time() < time(16):
        raise RuntimeError("archive transfer blocked during market window")

def _digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def _remote(root, digest):
    if not re.fullmatch(r"[A-Za-z0-9_-]+:[A-Za-z0-9_/-]+", root) or ".." in root:
        raise ValueError("invalid dedicated remote root")
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid SHA256")
    return root.rstrip("/") + "/" + digest

def _run(*args):
    _guard()
    subprocess.run(["rclone", *args, "--retries", "3", "--low-level-retries", "5",
                    "--contimeout", "15s", "--timeout", "60s", "--transfers", "1"],
                   check=True, timeout=1800, stdin=subprocess.DEVNULL)

def fetch_verified(root, digest, destination, size):
    remote = _remote(root, digest)
    target = Path(destination)
    if type(size) is not int or size <= 0:
        raise ValueError("invalid expected size")
    if target.exists() or target.is_symlink():
        raise FileExistsError(target)
    fd, name = tempfile.mkstemp(dir=target.parent, prefix=".drive-")
    os.close(fd)
    temp = Path(name)
    try:
        _run("copyto", remote, str(temp), "--ignore-times", "--max-transfer", str(size), "--cutoff-mode", "hard")
        if temp.stat().st_size != size or _digest(temp) != digest:
            raise ValueError("remote content mismatch")
        with temp.open("rb") as stream:
            os.fsync(stream.fileno())
        os.link(temp, target)
        return target
    finally:
        temp.unlink(missing_ok=True)

def upload_verified(root, source, digest, size, scratch):
    """Transfer an externally sealed immutable artifact; never prune source."""
    path = Path(source)
    remote = _remote(root, digest)
    if path.is_symlink() or not path.is_file() or path.stat().st_size != size or _digest(path) != digest:
        raise ValueError("source does not match seal")
    _run("copyto", str(path), remote, "--immutable")
    with tempfile.TemporaryDirectory(dir=scratch) as directory:
        fetch_verified(root, digest, Path(directory) / "verified", size)
    return remote
