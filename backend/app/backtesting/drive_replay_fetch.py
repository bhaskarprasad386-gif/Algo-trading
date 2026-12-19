"""Read-only rclone transport for verified replay cache.

Never operates on the live archive or controls backup services. The caller
must provide a verified backup-idle guard to VerifiedReplayCache.resolve.
"""
from __future__ import annotations

import os
import stat
from pathlib import Path
import re
import subprocess
import shutil
from typing import Callable

from .archive_integrity import ArchiveIntegrityError, parse_manifest
from .guarded_rclone import guarded_copyto, TransferDeferred, TransferFailed

_REMOTE = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
_SESSION = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_INSTRUMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")


class DriveReplayFetcher:
    """Fetch a session into a cache-owned staging directory only."""

    def __init__(self, *, remote: str = "gdrive", archive: str = "AlgoTrading-Historical",
                 timeout_seconds: int = 600,
                 runner: Callable[..., subprocess.CompletedProcess] = subprocess.run):
        if not _REMOTE.fullmatch(remote):
            raise ValueError("invalid rclone remote")
        if not _REMOTE.fullmatch(archive):
            raise ValueError("invalid archive folder")
        if type(timeout_seconds) is not int or timeout_seconds < 1:
            raise ValueError("invalid timeout")
        self.remote, self.archive = remote, archive
        self.timeout_seconds, self.runner = timeout_seconds, runner

    def __call__(self, session: str, stage: Path, *, guard: Callable[[], bool] | None = None,
                 min_free_bytes: int = 0) -> None:
        if not _SESSION.fullmatch(session):
            raise ValueError("invalid session")
        if type(min_free_bytes) is not int or min_free_bytes < 0:
            raise ValueError("min_free_bytes must be a non-negative integer")
        # Date validity and archive limits are checked by parse_manifest.
        stage = Path(stage)
        if stage.is_symlink() or not stage.is_dir():
            raise ArchiveIntegrityError("staging directory is unsafe")
        origin = f"{self.remote}:{self.archive}/{session}"
        manifest_path = stage / "manifest.json"
        self._copy(f"{origin}/manifest.json", manifest_path, guard=guard)
        try:
            fd = os.open(manifest_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        except OSError as exc:
            raise ArchiveIntegrityError("cannot safely open downloaded manifest") from exc
        try:
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode):
                raise ArchiveIntegrityError("downloaded manifest is not a regular file")
            if before.st_size > 1024 * 1024:
                raise ArchiveIntegrityError("downloaded manifest too large")
            payload = os.read(fd, 1024 * 1024 + 1)
            after = os.fstat(fd)
            identity_before = (before.st_dev, before.st_ino, before.st_size,
                               before.st_mtime_ns, before.st_ctime_ns)
            identity_after = (after.st_dev, after.st_ino, after.st_size,
                              after.st_mtime_ns, after.st_ctime_ns)
            if len(payload) != before.st_size or identity_before != identity_after:
                raise ArchiveIntegrityError("downloaded manifest changed during read")
            manifest = parse_manifest(payload)
        finally:
            os.close(fd)
        if manifest.session != session:
            raise ArchiveIntegrityError("remote session mismatch")
        # Reserve enough space for every declared part before starting any part download.
        # The cache performs a second reserve check before atomic publication.
        free_bytes = shutil.disk_usage(stage).free
        if free_bytes < manifest.total_bytes + min_free_bytes:
            from .verified_replay_cache import CacheDeferred
            raise CacheDeferred("insufficient free space for declared Drive session")
        for part in manifest.parts:
            self._copy(f"{origin}/{part.name}", stage / part.name, guard=guard)
        # The cache orchestrator independently verifies every SHA256 and size
        # before atomic publication. No file is trusted at download time.

    def _copy(self, source: str, destination: Path, *, guard: Callable[[], bool] | None = None) -> None:
        if destination.exists() or destination.is_symlink():
            raise ArchiveIntegrityError("staging destination already exists")
        if self.runner is subprocess.run:
            if not callable(guard):
                raise ValueError("active-transfer backup guard required")
            try:
                guarded_copyto(source, str(destination), guard=guard,
                               timeout_seconds=self.timeout_seconds)
            except TransferDeferred as exc:
                from .verified_replay_cache import CacheDeferred
                raise CacheDeferred("backup interrupted rclone transfer") from exc
            except TransferFailed as exc:
                raise ArchiveIntegrityError("rclone transfer failed") from exc
        else:
            # Injected runner is for deterministic tests only.
            cmd = ["rclone", "copyto", "--", source, str(destination)]
            try:
                result = self.runner(cmd, check=False, timeout=self.timeout_seconds,
                                     stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            except (OSError, subprocess.TimeoutExpired) as exc:
                raise ArchiveIntegrityError("rclone download unavailable or timed out") from exc
            if result.returncode != 0:
                raise ArchiveIntegrityError("rclone download failed")
        if destination.is_symlink() or not destination.is_file():
            raise ArchiveIntegrityError("rclone did not create a regular file; cannot safely open downloaded manifest")


def resolve_drive_session(cache, *, session: str, instrument: str,
                          guard: Callable[[], bool], fetcher: DriveReplayFetcher | None = None):
    """Fail closed unless a real backup-idle guard has been supplied."""
    if not isinstance(instrument, str) or not _INSTRUMENT.fullmatch(instrument):
        raise ValueError("invalid replay instrument identifier")
    if not callable(guard):
        raise ValueError("backup-idle guard is mandatory")
    fetcher = fetcher or DriveReplayFetcher()
    return cache.resolve(
        f"{instrument}-{session}", session,
        lambda stage: fetcher(
            session, stage, guard=guard, min_free_bytes=cache.min_free_bytes
        ),
        guard=guard,
    )
