"""Select all discovered historical sessions through an explicit completed-session cutoff.

The cutoff must come from the archive/session-finalization controller, never
from wall-clock date alone. Discovery does not imply verification.
"""
from __future__ import annotations

from datetime import date
from typing import Iterable

from .historical_timeline import SessionSource
from .multi_session_prepare import PreparationReport, prepare_historical_replay


def prepare_through_completed_session(
    inventory: Iterable[SessionSource],
    *,
    completed_through: str,
    resolve,
    guard,
    start: str | None = None,
) -> PreparationReport:
    """Include today's archive only after the caller confirms session completion.

    A local/Drive duplicate is resolved by the existing local-first verified
    cache resolver. Any unavailable selected date fails closed.
    """
    if not isinstance(completed_through, str):
        raise ValueError("completed session cutoff required")
    try:
        cutoff = date.fromisoformat(completed_through)
    except ValueError as exc:
        raise ValueError("invalid completed session cutoff") from exc
    if cutoff.isoformat() != completed_through:
        raise ValueError("noncanonical completed session cutoff")
    if start is not None:
        try:
            begin = date.fromisoformat(start)
        except (TypeError, ValueError) as exc:
            raise ValueError("invalid start date") from exc
        if begin.isoformat() != start or begin > cutoff:
            raise ValueError("start exceeds completed session cutoff")
    return prepare_historical_replay(
        inventory, resolve=resolve, guard=guard,
        start=start, end=completed_through, stop_on_error=True,
    )
