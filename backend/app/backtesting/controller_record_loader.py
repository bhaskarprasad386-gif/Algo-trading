"""Read-only loader for trusted, detached finalization controller records.

The directory is configured by the operator and MUST be separate from the
candidate replay cache. No rclone, network, deletion or backup interaction.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path
import os
import stat
from typing import Iterable

from .finalization_record import parse_finalization_record


def load_controller_records(
    trusted_root: Path, sessions: Iterable[str], *,
    max_record_bytes: int = 4096,
) -> dict[str, bytes]:
    """Load exactly one bounded, regular, non-symlink record per session."""
    if type(max_record_bytes) is not int or not 1 <= max_record_bytes <= 4096:
        raise ValueError("invalid controller record size limit")
    root = Path(trusted_root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("unsafe trusted controller directory")
    selected = tuple(sessions)
    if not selected or len(selected) != len(set(selected)):
        raise ValueError("missing or duplicate controller sessions")
    for day in selected:
        if not isinstance(day, str):
            raise ValueError("invalid controller session")
        try:
            parsed = date.fromisoformat(day)
        except ValueError as exc:
            raise ValueError("invalid controller session") from exc
        if parsed.isoformat() != day:
            raise ValueError("noncanonical controller session")
    result: dict[str, bytes] = {}
    for day in selected:
        path = root / (day + ".json")
        # O_NOFOLLOW prevents symlink substitution at open time.
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        fd = os.open(path, flags)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= max_record_bytes:
                raise ValueError("unsafe or oversized controller record")
            with os.fdopen(os.dup(fd), "rb") as handle:
                data = handle.read(max_record_bytes + 1)
            if len(data) != info.st_size:
                raise ValueError("controller record changed during read")
        finally:
            os.close(fd)
        record = parse_finalization_record(data)
        if record.session != day:
            raise ValueError("controller filename/session mismatch")
        result[day] = data
    return result
