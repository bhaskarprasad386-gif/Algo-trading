"""Provider-sequence integrity diagnostics; never invent sequence numbers."""
from __future__ import annotations

from threading import RLock
from typing import Any


class ProviderSequenceTracker:
    """Track provider sequence continuity independently for each instrument/session."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._last: dict[tuple[str, str], int] = {}
        self._metrics = {
            "observations": 0, "sequence_unavailable": 0, "gaps": 0,
            "missing_sequence_count": 0, "duplicates": 0, "out_of_order": 0,
            "session_resets": 0,
        }
        self._sessions: dict[str, str] = {}
        self._last_gap: dict[str, dict[str, Any]] = {}

    def observe(self, instrument_key: str, session_id: str | None, sequence: int | None) -> dict[str, Any]:
        key = str(instrument_key or "")
        session = str(session_id or "")
        if not key:
            return {"status": "UNTRACKED"}
        with self._lock:
            self._metrics["observations"] += 1
            if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0 or not session:
                self._metrics["sequence_unavailable"] += 1
                return {"status": "UNVERIFIABLE"}
            previous_session = self._sessions.get(key)
            if previous_session is not None and previous_session != session:
                self._metrics["session_resets"] += 1
            self._sessions[key] = session
            identity = (key, session)
            previous = self._last.get(identity)
            if previous is None:
                self._last[identity] = sequence
                return {"status": "BASELINE", "previous": None, "current": sequence}
            if sequence == previous:
                self._metrics["duplicates"] += 1
                return {"status": "DUPLICATE", "previous": previous, "current": sequence}
            if sequence < previous:
                self._metrics["out_of_order"] += 1
                return {"status": "OUT_OF_ORDER", "previous": previous, "current": sequence}
            gap = sequence - previous - 1
            self._last[identity] = sequence
            if gap:
                self._metrics["gaps"] += 1
                self._metrics["missing_sequence_count"] += gap
                self._last_gap[key] = {
                    "session_id": session, "previous": previous, "current": sequence,
                    "missing_count": gap, "recovery": "NOT_ATTEMPTED_NO_BROKER_SNAPSHOT_CONTRACT",
                }
                return {"status": "GAP", **self._last_gap[key]}
            return {"status": "CONTIGUOUS", "previous": previous, "current": sequence}

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {**self._metrics, "last_gaps_by_instrument": {
                key: dict(value) for key, value in self._last_gap.items()
            }}
