"""Bounded selected-contract provider-session provenance for live and replay."""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

MAX_RETIRED_SESSIONS_PER_KEY = 64
MAX_TRACKED_CONTRACT_KEYS = 128


class SessionDecision(str, Enum):
    ACCEPT = "ACCEPT"
    CHANGED = "CHANGED"
    REJECT = "REJECT"
    EXHAUSTED = "EXHAUSTED"


@dataclass
class _Session:
    current: str | None = None
    retired: set[str] = field(default_factory=set)
    last_receive_ns: int = 0


class ProviderSessionFence:
    """A provider session is opaque; missing IDs never erase known provenance.

    A known transition advances a local receive floor for every selected role.
    Never accept a previously retired ID, even when its receive clock advances.
    Bound retained identities and fail closed on exhaustion; the live adapter
    can retire its lane and establish a new receive floor on normal recovery.
    No raw session identifiers are exposed through scanner telemetry.
    """

    def __init__(self, keys):
        self._keys = frozenset(keys)
        if not 1 <= len(self._keys) <= 5:
            raise ValueError("provider fence requires 1..5 selected identities")
        self._states: dict[str, _Session] = {}
        self.floor_ns = 0
        self.exhausted = False

    def observe(self, key: str, session: str | None, receive_ns: int) -> SessionDecision:
        if self.exhausted:
            return SessionDecision.EXHAUSTED
        if (key not in self._keys or type(receive_ns) is not int
                or receive_ns <= 0 or receive_ns < self.floor_ns
                or (session is not None and (not isinstance(session, str)
                                             or not session.strip() or len(session) > 256))):
            return SessionDecision.REJECT
        if key not in self._states and len(self._states) >= MAX_TRACKED_CONTRACT_KEYS:
            self.exhausted = True
            return SessionDecision.EXHAUSTED
        state = self._states.setdefault(key, _Session())
        if receive_ns <= state.last_receive_ns or (session is not None and session in state.retired):
            return SessionDecision.REJECT
        if session is not None and state.current is not None and session != state.current:
            if len(state.retired) >= MAX_RETIRED_SESSIONS_PER_KEY:
                self.exhausted = True
                return SessionDecision.EXHAUSTED
            state.retired.add(state.current)
            state.current = session
            state.last_receive_ns = receive_ns
            self.floor_ns = receive_ns
            return SessionDecision.CHANGED
        if session is not None:
            state.current = session
        state.last_receive_ns = receive_ns
        return SessionDecision.ACCEPT

    def rotate_keys(self, keys, *, reset_keys=()) -> None:
        new_keys = frozenset(keys)
        if not 1 <= len(new_keys) <= 5:
            raise ValueError("provider fence requires 1..5 selected identities")
        self._keys = new_keys
        # Retain retired sessions even for temporarily deselected ATM contracts.
        # Clearing provenance here allows a delayed callback from an old session
        # to be accepted when the same contract is selected again.
        # Explicit reset_keys may clear the active receive clock, but must not
        # resurrect a retired provider session.
        for key in reset_keys:
            state = self._states.get(key)
            if state is not None:
                state.last_receive_ns = max(state.last_receive_ns, self.floor_ns)
