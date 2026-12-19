"""Plan multi-session historical replay from verified inventory snapshots.

No assumption that calendar days are trading days. Discovery adapters supply
actual session dates from Drive and local archives. This planner does not
read live sockets, mutate backups, or silently skip missing sessions.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Iterable


class TimelineError(ValueError):
    pass


@dataclass(frozen=True)
class SessionSource:
    session: str
    source: str  # 'local' or 'drive'
    verified: bool
    complete: bool


@dataclass(frozen=True)
class TimelinePlan:
    sessions: tuple[SessionSource, ...]
    excluded: tuple[SessionSource, ...]
    latest_verified: str | None
    requested_start: str | None
    requested_end: str | None

    @property
    def runnable(self) -> bool:
        return bool(self.sessions) and not self.excluded


def _day(value: str) -> date:
    try:
        if not isinstance(value, str) or len(value) != 10:
            raise ValueError()
        parsed = date.fromisoformat(value)
        if parsed.isoformat() != value:
            raise ValueError()
        return parsed
    except ValueError as exc:
        raise TimelineError(f"invalid session date: {value!r}") from exc


def plan_timeline(inventory: Iterable[SessionSource], *,
                  start: str | None = None,
                  end: str | None = None,
                  require_contiguous_inventory: bool = False) -> TimelinePlan:
    """Prefer verified local copy, then verified Drive copy, for each session.

    'Contiguous' means every *discovered trading session* is usable; gaps in
    discovery cannot be identified without an authoritative exchange calendar.
    """
    lower = _day(start) if start is not None else None
    upper = _day(end) if end is not None else None
    if lower is not None and upper is not None and lower > upper:
        raise TimelineError("start is after end")
    grouped: dict[str, list[SessionSource]] = {}
    for item in inventory:
        if not isinstance(item, SessionSource) or item.source not in {"drive", "local"}:
            raise TimelineError("invalid source inventory")
        day = _day(item.session)
        if type(item.verified) is not bool or type(item.complete) is not bool:
            raise TimelineError("invalid verification flags")
        if (lower is not None and day < lower) or (upper is not None and day > upper):
            continue
        grouped.setdefault(item.session, []).append(item)
    selected: list[SessionSource] = []
    excluded: list[SessionSource] = []
    for session in sorted(grouped):
        candidates = grouped[session]
        good = [x for x in candidates if x.verified and x.complete]
        if good:
            selected.append(sorted(good, key=lambda x: (x.source != "local", x.source))[0])
        else:
            excluded.append(sorted(candidates, key=lambda x: x.source)[0])
    if require_contiguous_inventory and excluded:
        raise TimelineError("one or more discovered sessions are unverified or incomplete")
    return TimelinePlan(tuple(selected), tuple(excluded),
                        selected[-1].session if selected else None, start, end)
