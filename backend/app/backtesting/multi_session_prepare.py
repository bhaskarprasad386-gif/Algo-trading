"""Fail-closed multi-session replay preparation from verified cache entries.

Discovery is untrusted: each selected session must be resolved through the
existing SHA256-verifying cache before it becomes eligible for strategy replay.
No live scanner or backup service interaction.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable

from .historical_timeline import SessionSource, TimelineError, plan_timeline
from .verified_replay_cache import CacheEntry, CacheDeferred


@dataclass(frozen=True)
class PreparedSession:
    session: str
    source: str
    path: Path
    part_count: int
    total_bytes: int


@dataclass(frozen=True)
class PreparationReport:
    ready: tuple[PreparedSession, ...]
    failed: tuple[tuple[str, str], ...]
    latest_verified: str | None

    @property
    def complete(self) -> bool:
        return bool(self.ready) and not self.failed


def prepare_historical_replay(
    inventory: Iterable[SessionSource],
    *,
    resolve: Callable[[str, str], CacheEntry],
    guard: Callable[[], bool],
    start: str | None = None,
    end: str | None = None,
    stop_on_error: bool = True,
) -> PreparationReport:
    """Prepare discovered sessions oldest to newest, verifying every entry.

    resolve(session, source) must use VerifiedReplayCache and return an
    independently verified CacheEntry. No partial result is marked complete.
    """
    if not callable(resolve) or not callable(guard):
        raise TypeError("resolver and backup guard required")
    if type(stop_on_error) is not bool:
        raise ValueError("invalid error policy")
    # Inventory is *discovered*, not yet verified. The planner's verified
    # flag is deliberately not trusted until cache resolution succeeds.
    raw = tuple(inventory)
    candidates = []
    for item in raw:
        if not isinstance(item, SessionSource):
            raise TimelineError("invalid inventory item")
        candidates.append(SessionSource(item.session, item.source, True, True))
    plan = plan_timeline(candidates, start=start, end=end)
    sessions = sorted({x.session for x in plan.sessions})
    ready = []
    failed = []
    for session in sessions:
        sources = sorted({x.source for x in raw if x.session == session},
                         key=lambda source: (source != "local", source))
        if not guard():
            failed.append((session, "backup guard declined replay"))
            break
        errors = []
        for source in sources:
            try:
                entry = resolve(session, source)
                if not isinstance(entry, CacheEntry) or entry.session != session:
                    raise TimelineError("resolver returned wrong session")
                if entry.path.is_symlink() or not entry.path.is_dir():
                    raise TimelineError("resolver returned unsafe path")
                if type(entry.part_count) is not int or entry.part_count < 1:
                    raise TimelineError("resolver returned invalid part count")
                if type(entry.total_bytes) is not int or entry.total_bytes < 1:
                    raise TimelineError("resolver returned invalid size")
                ready.append(PreparedSession(session, source, entry.path,
                                             entry.part_count, entry.total_bytes))
                break
            except CacheDeferred:
                failed.append((session, "backup or resource guard deferred replay"))
                return PreparationReport(tuple(ready), tuple(failed),
                                         ready[-1].session if ready else None)
            except (OSError, ValueError, RuntimeError) as exc:
                errors.append(f"{source}: {type(exc).__name__}")
        else:
            failed.append((session, "; ".join(errors) or "no verified source"))
            if stop_on_error:
                break
    return PreparationReport(tuple(ready), tuple(failed),
                             ready[-1].session if ready else None)
