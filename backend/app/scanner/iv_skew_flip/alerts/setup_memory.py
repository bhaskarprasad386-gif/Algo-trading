"""Bounded causal directional setup memory, observation-only.

This is deliberately independent of live alert authorization and recorder I/O.
A gap, contract/session shift, stale observation or opposing evidence invalidates
the previous setup. No timer, background task, broker call or persistence.
"""
from dataclasses import dataclass
from collections import deque
from math import isfinite

NS = 1_000_000_000
ALLOWED = frozenset(("NIFTY", "BANKNIFTY"))
DIRECTIONS = frozenset(("BULLISH", "BEARISH"))

@dataclass(frozen=True, slots=True)
class SetupEvidence:
    symbol: str
    expiry: str
    session: str
    source_ns: int
    direction: str
    strength: float
    quality: bool
    token: str = ""

class DirectionalSetupMemory:
    """Only evidence that passes validation is retained. Never emits signals."""
    def __init__(self, *, window_seconds=3600, max_points=256, max_gap_seconds=600,
                 min_points=3, min_span_seconds=60):
        if not (0 < window_seconds <= 3600 and 1 <= max_points <= 4096
                and 0 < max_gap_seconds <= window_seconds and 2 <= min_points <= max_points
                and 0 < min_span_seconds <= window_seconds):
            raise ValueError("invalid setup memory bounds")
        self.window_ns = window_seconds * NS
        self.gap_ns = max_gap_seconds * NS
        self.max_points = max_points
        self.min_points = min_points
        self.min_span_ns = min_span_seconds * NS
        self._history = {}
        self._version = {}

    def reset(self, symbol):
        self._history.pop(symbol, None)
        self._version[symbol] = self._version.get(symbol, 0) + 1

    def observe(self, evidence: SetupEvidence, *, now_ns: int, sequence_gap=False):
        base = {"authorization": "OBSERVATION_ONLY", "state": "WATCH",
                "direction": None, "evidence_count": 0}
        if evidence.symbol not in ALLOWED:
            return {**base, "reason": "WRONG_UNIVERSE"}
        if (type(now_ns) is not int or now_ns <= 0 or
                type(evidence.source_ns) is not int or
                not 0 < evidence.source_ns <= now_ns or
                not evidence.expiry or not evidence.session or
                evidence.direction not in DIRECTIONS or
                type(evidence.strength) not in (int, float) or
                not isfinite(evidence.strength) or not 0 < evidence.strength <= 1 or
                type(evidence.quality) is not bool or not evidence.quality):
            self.reset(evidence.symbol)
            return {**base, "reason": "INVALID_OR_UNTRUSTED_EVIDENCE",
                    "version": self._version[evidence.symbol]}
        if now_ns - evidence.source_ns > self.gap_ns:
            self.reset(evidence.symbol)
            return {**base, "reason": "STALE_EVIDENCE",
                    "version": self._version[evidence.symbol]}
        history = self._history.get(evidence.symbol)
        if sequence_gap:
            self.reset(evidence.symbol)
            history = None
        if history:
            prev = history[-1]
            if (prev.expiry != evidence.expiry or prev.session != evidence.session
                    or prev.token != evidence.token):
                self.reset(evidence.symbol)
                history = None
            elif evidence.source_ns <= prev.source_ns:
                self.reset(evidence.symbol)
                return {**base, "reason": "NON_MONOTONE_EVIDENCE",
                        "version": self._version[evidence.symbol]}
            elif evidence.source_ns - prev.source_ns > self.gap_ns:
                self.reset(evidence.symbol)
                history = None
            elif prev.direction != evidence.direction:
                self.reset(evidence.symbol)
                history = None
        if history is None:
            history = deque(maxlen=self.max_points)
            self._history[evidence.symbol] = history
        history.append(evidence)
        while history and evidence.source_ns-history[0].source_ns > self.window_ns:
            history.popleft()
        count = len(history)
        span = history[-1].source_ns-history[0].source_ns
        state = "FORMING" if count >= self.min_points and span >= self.min_span_ns else "WATCH"
        return {**base, "state": state, "direction": evidence.direction,
                "evidence_count": count, "span_seconds": span/NS,
                "version": self._version.get(evidence.symbol, 0),
                "last_source_ns": evidence.source_ns,
                "reason": "CAUSAL_OBSERVATION_ONLY"}
