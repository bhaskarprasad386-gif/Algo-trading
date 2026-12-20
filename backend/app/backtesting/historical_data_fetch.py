"""Strategy-neutral historical archive coordinator (local-first, Drive fallback).

No scanner imports, trading rules, broker connections or backup mutations.
A session is never marked complete unless the selected source verified it.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import hashlib
import os
import stat
from pathlib import Path
from typing import Callable, Sequence

# Explicit metadata operations remain separate from verified payload handoff.
from .drive_catalog_refresh import (
    lookup_drive_sessions as lookup_drive_sessions,
    refresh_drive_catalog as refresh_drive_catalog,
)
from .drive_stream_verify import (
    compare_drive_snapshots as compare_drive_snapshots,
    plan_drive_verification as plan_drive_verification,
    verify_drive_sessions as verify_drive_sessions,
)
from .drive_parquet import read_drive_batches as read_drive_batches
from .journal_coverage import (
    audit_drive_coverage as audit_drive_coverage,
    audit_journal_coverage as audit_journal_coverage,
)
from .journal_parquet import read_journal_batches as read_journal_batches
from .journal_readiness import journal_readiness as journal_readiness
from .journal_windows import common_windows as common_windows, read_common_batches as read_common_batches
from .journal_schedule import plan_journal_range as plan_journal_range
from .drive_alert_backtest import DriveDataFetchResult, fetch_drive_historical_data
from .local_historical_data_fetch import LocalDataFetchResult, fetch_local_historical_data


@dataclass(frozen=True)
class HistoricalSession:
    session: str
    source: str
    files: tuple[object, ...]


@dataclass(frozen=True)
class HistoricalFetchReport:
    sessions: tuple[HistoricalSession, ...]
    failed: tuple[tuple[str, str], ...]
    deferred: bool
    requested: tuple[str, ...]

    @property
    def complete(self) -> bool:
        return bool(self.requested) and not self.failed and not self.deferred and (
            tuple(x.session for x in self.sessions) == self.requested
        )


def fetch_historical_sessions(
    *, archive_root: str | Path, cache_root: str | Path,
    guard: Callable[[], bool], sessions: Sequence[str],
    instrument: str = "NIFTY",
    remote: str = "gdrive", archive: str = "AlgoTrading-Historical",
    local_fetch: Callable[..., LocalDataFetchResult] = fetch_local_historical_data,
    drive_fetch: Callable[..., DriveDataFetchResult] = fetch_drive_historical_data,
) -> HistoricalFetchReport:
    """Resolve explicitly requested sessions, preferring verified local files.

    Drive is queried only for dates not verified locally. Failures and missing
    dates remain explicit. No implicit NSE trading-calendar assumptions.
    """
    if not callable(guard):
        raise TypeError("backup-idle guard required")
    if not isinstance(instrument, str) or not instrument or len(instrument) > 64 or not all(ch.isascii() and (ch.isalnum() or ch in "._-") for ch in instrument) or not instrument[0].isalnum():
        raise ValueError("invalid instrument identifier")
    if isinstance(sessions, (str, bytes)):
        raise ValueError("sessions must be a date sequence")
    requested = tuple(sessions)
    if not requested:
        raise ValueError("sessions must be nonempty")
    for value in requested:
        if not isinstance(value, str) or len(value) != 10:
            raise ValueError("invalid ISO session date")
        try:
            if date.fromisoformat(value).isoformat() != value:
                raise ValueError("invalid ISO session date")
        except ValueError as exc:
            raise ValueError("invalid ISO session date") from exc
    if len(set(requested)) != len(requested):
        raise ValueError("sessions must be unique")
    requested = tuple(sorted(requested))
    if not guard():
        return HistoricalFetchReport((), (), True, requested)

    # Missing local archive roots are normal after VPS retention cleanup:
    # Drive remains the authoritative fallback. Other local errors fail closed.
    root = Path(archive_root)
    if root.is_symlink():
        raise ValueError("unsafe local archive root")
    if root.exists():
        local = local_fetch(
            archive_root=root, guard=guard,
            start=requested[0], end=requested[-1],
        )
    else:
        local = LocalDataFetchResult((), (), (), False)
    by_local: dict[str, list[object]] = {}
    for item in local.files:
        by_local.setdefault(item.session, []).append(item)
    local_ok = set(local.verified_sessions) & set(requested)
    chosen = {
        day: HistoricalSession(day, "local", tuple(by_local[day]))
        for day in local_ok if by_local.get(day)
    }
    if local.deferred or not guard():
        return HistoricalFetchReport(
            tuple(chosen[day] for day in requested if day in chosen),
            (), True, requested,
        )
    missing = tuple(day for day in requested if day not in chosen)
    local_failed = dict(local.failed_sessions)
    drive_failed: dict[str, str] = {}
    if missing:
        remote_result = drive_fetch(
            cache_root=cache_root, guard=guard, instrument=instrument,
            sessions=missing, remote=remote, archive=archive,
        )
        verified_drive = {item.session for item in remote_result.fetched_sessions}
        if verified_drive:
            remote_files: dict[str, list[object]] = {}
            for item in remote_result.files:
                remote_files.setdefault(item.session, []).append(item)
            for day in missing:
                if day in verified_drive and remote_files.get(day):
                    chosen[day] = HistoricalSession(day, "drive", tuple(remote_files[day]))
        drive_failed = dict(remote_result.failed_sessions)
        if remote_result.error and not drive_failed:
            drive_failed = {day: remote_result.error for day in missing if day not in chosen}
    failures = tuple(
        (day, "; ".join(filter(None, ("local: " + local_failed[day] if day in local_failed else "", "drive: " + drive_failed[day] if day in drive_failed else ""))) or "historical session unavailable or unverified")
        for day in requested if day not in chosen
    )
    return HistoricalFetchReport(
        tuple(chosen[day] for day in requested if day in chosen),
        failures, not guard(), requested,
    )

def read_verified_historical_file(
    report: HistoricalFetchReport, *, session: str, name: str,
    max_bytes: int, guard: Callable[[], bool],
) -> bytes:
    """Bounded, opaque SHA256 re-verification at handoff time.

    File paths in a previous report are not durable proof of unchanged bytes.
    No format parsing, indicators, scanner execution or live-feed access.
    """
    if not report.complete:
        raise RuntimeError("historical fetch report incomplete; verified handoff unavailable")
    if not callable(guard) or not guard():
        raise RuntimeError("backup guard deferred historical handoff")
    if type(max_bytes) is not int or max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    selected = next((item for item in report.sessions if item.session == session), None)
    if selected is None:
        raise KeyError("session not verified in report")
    part = next((item for item in selected.files if item.name == name), None)
    if part is None:
        raise KeyError("file not listed in verified session")
    if type(part.bytes) is not int or part.bytes < 0 or part.bytes > max_bytes:
        raise ValueError("file exceeds caller byte limit")
    if not isinstance(part.sha256, str) or len(part.sha256) != 64:
        raise ValueError("invalid expected checksum")
    path = getattr(part, "local_path", None)
    if path is None:
        path = part.path
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) |
                 getattr(os, "O_NONBLOCK", 0))
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or before.st_size != part.bytes:
            raise ValueError("historical file size or type changed")
        digest = hashlib.sha256()
        payload = bytearray()
        while len(payload) < part.bytes:
            if not guard():
                raise RuntimeError("backup guard interrupted historical handoff")
            block = os.read(fd, min(1024 * 1024, part.bytes - len(payload)))
            if not block:
                raise ValueError("historical file truncated")
            digest.update(block)
            payload.extend(block)
        after = os.fstat(fd)
        identity = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
        if identity(before) != identity(after) or digest.hexdigest() != part.sha256:
            raise ValueError("historical file changed or checksum mismatch")
        if not guard():
            raise RuntimeError("backup guard interrupted historical handoff")
        return bytes(payload)
    finally:
        os.close(fd)
