"""Opt-in, non-authorizing India VIX advisory lane.

Receives only verified ticks supplied by the existing Angel One shared runner.
No subscriptions, socket ownership, persistence, alerts or trading orders.
"""
from __future__ import annotations
from copy import deepcopy
from .india_vix_feed_adapter import adapt_verified_vix_tick
from .india_vix_regime import IndiaVIXRegime

class IndiaVIXAdvisoryLane:
    def __init__(self, *, expected_token: str, enabled: bool = False):
        self._token = expected_token
        self._enabled = enabled is True
        self._regime = IndiaVIXRegime()
        self._last = {"authorization": "OBSERVATION_ONLY", "status": "DISABLED"}

    def on_verified_shared_tick(self, tick, *, now_ns: int):
        if not self._enabled:
            return deepcopy(self._last)
        adapted = adapt_verified_vix_tick(tick, expected_token=self._token,
                                          now_ns=now_ns)
        if adapted["status"] != "VERIFIED":
            self._regime.reset()
            self._last = {"authorization": "OBSERVATION_ONLY",
                          "status": adapted["status"]}
            return deepcopy(self._last)
        self._last = self._regime.observe(adapted["point"], now_ns=now_ns)
        return deepcopy(self._last)

    def snapshot(self, *, now_ns: int):
        if not self._enabled:
            return {"authorization": "OBSERVATION_ONLY", "status": "DISABLED"}
        if type(now_ns) is not int or now_ns <= 0:
            return {"authorization": "OBSERVATION_ONLY", "status": "INVALID_CLOCK"}
        last_source_ns = self._last.get("last_source_ns")
        if type(last_source_ns) is int and (now_ns < last_source_ns or
                                            now_ns-last_source_ns > 90_000_000_000):
            self._regime.reset()
            self._last = {"authorization": "OBSERVATION_ONLY",
                          "status": "STALE_SOURCE"}
        return deepcopy(self._last)
