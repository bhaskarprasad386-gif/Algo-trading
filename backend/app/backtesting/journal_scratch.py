"""Crash recovery for disposable Linux journal restore directories only."""
from contextlib import contextmanager
import os
from pathlib import Path
import re
import stat
import tempfile

from .drive_catalog_refresh import _idle

PREFIX = "journal-audit-v2-"
MARKER = ".detached-restore-v2"
PAYLOAD = re.compile(
    r"shared_index_observations_\d{4}_\d{2}_\d{2}\.sqlite3(?:-wal|-shm|-journal)?"
    r"|export\.partial|\d{4}-\d{2}-\d{2}-[0-9a-f]{64}\.parquet"
)


@contextmanager
def restore_folder(state):
    import fcntl
    tmp = tempfile.TemporaryDirectory(dir=state, prefix=PREFIX)
    folder = Path(tmp.name)
    fd = os.open(folder, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        (folder / MARKER).touch(mode=0o600, exist_ok=False)
        yield folder
    finally:
        try:
            tmp.cleanup()
        finally:
            os.close(fd)


def _reclaim(parent, name, guard):
    import fcntl
    fd = os.open(name, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY, dir_fd=parent)
    try:
        folder = os.fstat(fd)
        if (folder.st_uid != os.geteuid() or folder.st_mode & 0o077
                or folder.st_dev != os.fstat(parent).st_dev):
            return 0
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0
        names = os.listdir(fd)
        if MARKER not in names or len(names) > 7:
            return 0
        size = 0
        for entry in names:
            item = os.stat(entry, dir_fd=fd, follow_symlinks=False)
            if (not stat.S_ISREG(item.st_mode) or item.st_uid != os.geteuid()
                    or item.st_nlink != 1 or item.st_dev != folder.st_dev):
                return 0
            if entry == MARKER:
                if item.st_size or item.st_mode & 0o077:
                    return 0
            elif not PAYLOAD.fullmatch(entry):
                return 0
            size += item.st_size
        _idle(guard)
        if not os.path.samestat(folder, os.stat(name, dir_fd=parent, follow_symlinks=False)):
            return 0
        # Keep the marker until last so an interrupted cleanup is retryable.
        for entry in names:
            if entry != MARKER:
                os.unlink(entry, dir_fd=fd)
        os.unlink(MARKER, dir_fd=fd)
        os.rmdir(name, dir_fd=parent)
        return size
    finally:
        os.close(fd)


def recover_scratch(state, guard):
    """Return logical bytes removed. Skip live jobs and unrecognized material."""
    _idle(guard)
    parent = os.open(state, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
    try:
        root = os.fstat(parent)
        if root.st_uid != os.geteuid() or root.st_mode & 0o077:
            return 0
        removed = 0
        for name in os.listdir(parent):
            if not re.fullmatch(PREFIX + r"[a-z0-9_]{8}", name):
                continue
            try:
                removed += _reclaim(parent, name, guard)
            except (FileNotFoundError, NotADirectoryError):
                # A concurrent job finished, or the entry is a link or file.
                continue
        return removed
    finally:
        os.close(parent)
