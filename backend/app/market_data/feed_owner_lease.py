"""Process-lifetime, local OS lock for the only live broker feed owner.

The configured lock file is never unlinked. Leaving the inode stable is what
prevents another process from acquiring a different lock for the same path.
A process that fails startup releases its descriptor when it exits.
"""
from __future__ import annotations

import fcntl
import os
from threading import Lock

PRODUCTION_FEED_OWNER_LOCK = "/run/lock/algo-trading-feed.lock"

_guard = Lock()
_owner_fd: int | None = None


class FeedOwnerLeaseUnavailable(RuntimeError):
    """An existing process still owns the broker feed."""


def acquire_feed_owner_lease(path: str) -> None:
    """Fail startup before starting any socket when another owner exists.

    Empty path is the explicit dev/test opt-out. Production systemd always
    supplies a stable path. Hold the descriptor until process exit, including
    incomplete shutdown, rather than permitting an overlapping broker owner.
    """
    global _owner_fd
    if not path:
        return
    with _guard:
        if _owner_fd is not None:
            raise FeedOwnerLeaseUnavailable("shared market-data owner lease is already held in this process")
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise FeedOwnerLeaseUnavailable("another process owns the shared market-data feed") from exc
        except BaseException:
            os.close(fd)
            raise
        _owner_fd = fd
