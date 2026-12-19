"""Bounded read-only rclone subprocess with cooperative backup cancellation."""
from __future__ import annotations

import os
import signal
import subprocess
import time
from typing import Callable


class TransferDeferred(RuntimeError):
    """Backup became active or could not be inspected."""


class TransferFailed(RuntimeError):
    """Transfer failed, timed out or could not be started."""


def guarded_copyto(source: str, destination: str, *, guard: Callable[[], bool],
                   timeout_seconds: float = 600, poll_seconds: float = 0.5,
                   grace_seconds: float = 2.0) -> None:
    """Copy only into caller-owned staging; never touch the remote source.

    Caller is responsible for safe source/destination validation and for
    verifying SHA256 before publishing the staged file.
    """
    if not callable(guard):
        raise ValueError("guard required")
    if timeout_seconds <= 0 or poll_seconds <= 0 or grace_seconds <= 0:
        raise ValueError("timeouts must be positive")
    if not guard():
        raise TransferDeferred("backup not idle before transfer")
    cmd = ["rclone", "copyto", "--", source, destination]
    try:
        process = subprocess.Popen(cmd, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                   start_new_session=True)
    except OSError as exc:
        raise TransferFailed("cannot start rclone") from exc
    deadline = time.monotonic() + timeout_seconds
    try:
        while True:
            # Always check backup state even when the transfer just completed.
            if not guard():
                raise TransferDeferred("backup became active or unknown")
            status = process.poll()
            if status is not None:
                if status != 0:
                    raise TransferFailed("rclone returned nonzero status")
                return
            if time.monotonic() >= deadline:
                raise TransferFailed("rclone transfer timeout")
            time.sleep(min(poll_seconds, max(0.0, deadline - time.monotonic())))
    finally:
        if process.poll() is None:
            # rclone can spawn helpers: signal only its own new process group.
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=grace_seconds)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
