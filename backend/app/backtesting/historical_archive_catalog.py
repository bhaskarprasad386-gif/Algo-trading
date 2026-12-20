"""R1 catalog projections; discovery metadata is never proof of integrity."""
from __future__ import annotations
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from typing import Iterable

from .physical_archive_inventory import ArchiveCandidate


@dataclass(frozen=True)
class SessionCatalogEntry:
    session: str
    snapshot_count: int
    formats: tuple[str, ...]
    manifest_remotes: tuple[str, ...]
    integrity_status: str = "UNVERIFIED"
    coverage_status: str = "UNKNOWN"


def build_session_catalog(candidates: Iterable[ArchiveCandidate]) -> tuple[SessionCatalogEntry, ...]:
    by_date: dict[str, list[ArchiveCandidate]] = {}
    seen = set()
    for item in candidates:
        if not isinstance(item, ArchiveCandidate) or item.verified is not False:
            raise ValueError("catalog only accepts unverified discovery candidates")
        if item.manifest_remote in seen:
            raise ValueError("duplicate manifest in catalog")
        seen.add(item.manifest_remote)
        by_date.setdefault(item.session, []).append(item)
    return tuple(SessionCatalogEntry(
        session=session,
        snapshot_count=len(items),
        formats=tuple(sorted({i.archive_format for i in items})),
        manifest_remotes=tuple(sorted(i.manifest_remote for i in items)),
    ) for session, items in sorted(by_date.items()))


def catalog_range(entries: Iterable[SessionCatalogEntry], *, start: str, end: str) -> dict:
    """Calendar range only: never assume weekdays are exchange sessions."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if last < first or (last - first).days > 3660:
        raise ValueError("invalid catalog range")
    selected = {item.session: item for item in entries if start <= item.session <= end}
    days = (last - first).days + 1
    return {
        "start": start, "end": end,
        "calendar_days": days,
        "discovered_dates": sorted(selected),
        "not_discovered_calendar_dates": [
            (first + timedelta(days=i)).isoformat() for i in range(days)
            if (first + timedelta(days=i)).isoformat() not in selected
        ],
        "sessions": [asdict(selected[key]) for key in sorted(selected)],
        "trading_calendar_validated": False,
        "all_sessions_verified": False,
    }
