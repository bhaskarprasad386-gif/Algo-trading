"""Serialize archive CLI operations without acquiring the live feed lock."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path

@contextmanager
def archive_lock(catalog):
    path=Path(catalog).resolve().with_suffix(".archive.lock")
    fd=os.open(path,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    try:
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)
