"""Strategy-neutral historical archive coordinator (local-first, Drive fallback).

No scanner imports, trading rules, broker connections or backup mutations.
A session is never marked complete unless the selected source verified it.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Callable, Sequence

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
        (day, drive_failed.get(day, "historical session unavailable or unverified"))
        for day in requested if day not in chosen
    )
    return HistoricalFetchReport(
        tuple(chosen[day] for day in requested if day in chosen),
        failures, not guard(), requested,
    )
