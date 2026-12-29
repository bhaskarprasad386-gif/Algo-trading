"""Fail-closed guard for orphaned experimental ingress files.

This is an inventory check only. It never opens record contents, recovers,
truncates, renames or deletes files. The canonical journal remains the only
durable admission authority.
"""
from pathlib import Path
import stat


def require_no_unreconciled_secondary_spool(journal_path: str | Path) -> None:
    candidate = Path(f"{journal_path}.ingress_overflow")
    try:
        metadata = candidate.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_size:
        raise RuntimeError(
            "unreconciled experimental ingress spool; manual read-only inventory "
            "required before starting the recorder (no automatic recovery)"
        )
