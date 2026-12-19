"""Strategy-neutral local historical archive discovery and integrity hand-off.

Read-only: never imports scanners, replays data, modifies backups, or starts
market-data services. The caller decides what to analyze later.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Callable

from .archive_integrity import ArchiveIntegrityError, parse_manifest, verify_parts
from .session_inventory import discover_local_sessions


@dataclass(frozen=True)
class LocalArchiveFile:
    session: str
    name: str
    bytes: int
    sha256: str
    path: Path


@dataclass(frozen=True)
class LocalDataFetchResult:
    verified_sessions: tuple[str, ...]
    files: tuple[LocalArchiveFile, ...]
    failed_sessions: tuple[tuple[str, str], ...]
    deferred: bool

    @property
    def complete(self) -> bool:
        return bool(self.verified_sessions) and not self.failed_sessions and not self.deferred


def fetch_local_historical_data(
    *, archive_root: str | Path, guard: Callable[[], bool],
    start: str | None = None, end: str | None = None,
) -> LocalDataFetchResult:
    """Verify existing local session archives without copying or parsing ticks.

    The source directory must be a trusted, immutable archive snapshot rather
    than a live recorder directory. SHA256 and manifest metadata are checked.
    """
    if not callable(guard):
        raise TypeError("backup-idle guard required")
    def bound(value: str | None) -> date | None:
        if value is None:
            return None
        if not isinstance(value, str) or len(value) != 10:
            raise ValueError("invalid ISO session bound")
        try:
            day = date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError("invalid ISO session bound") from exc
        if day.isoformat() != value:
            raise ValueError("invalid ISO session bound")
        return day
    lower, upper = bound(start), bound(end)
    if lower is not None and upper is not None and lower > upper:
        raise ValueError("start is after end")
    if not guard():
        return LocalDataFetchResult((), (), (), True)
    root = Path(archive_root)
    inventory = discover_local_sessions(root)
    verified, files, failed = [], [], []
    for item in inventory:
        day = date.fromisoformat(item.session)
        if (lower is not None and day < lower) or (upper is not None and day > upper):
            continue
        if not guard():
            return LocalDataFetchResult(tuple(verified), tuple(files), tuple(failed), True)
        folder = root / item.session
        try:
            if folder.is_symlink() or not folder.is_dir():
                raise ArchiveIntegrityError("unsafe archive directory")
            manifest_path = folder / "manifest.json"
            if manifest_path.is_symlink() or not manifest_path.is_file():
                raise ArchiveIntegrityError("unsafe or missing manifest")
            # Bound the manifest read before allocating large payloads.
            with manifest_path.open("rb") as stream:
                raw = stream.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024:
                raise ArchiveIntegrityError("oversized manifest")
            manifest = parse_manifest(raw)
            if manifest.session != item.session:
                raise ArchiveIntegrityError("session mismatch")
            expected = {"manifest.json", *(part.name for part in manifest.parts)}
            if {p.name for p in folder.iterdir()} != expected:
                raise ArchiveIntegrityError("archive inventory mismatch")
            if any(p.is_symlink() or not p.is_file() for p in folder.iterdir()):
                raise ArchiveIntegrityError("unsafe archive member")
            verify_parts(folder, manifest, expected_session=item.session, guard=guard)
            if not guard():
                return LocalDataFetchResult(tuple(verified), tuple(files), tuple(failed), True)
            files.extend(LocalArchiveFile(item.session, part.name, part.bytes,
                                          part.sha256, folder / part.name)
                         for part in manifest.parts)
            verified.append(item.session)
        except ArchiveIntegrityError as exc:
            if "backup guard deferred archive verification" in str(exc):
                return LocalDataFetchResult(tuple(verified), tuple(files), tuple(failed), True)
            failed.append((item.session, type(exc).__name__))
        except (OSError, ValueError, RuntimeError) as exc:
            failed.append((item.session, type(exc).__name__))
    return LocalDataFetchResult(tuple(verified), tuple(files), tuple(failed), False)
