"""Observation-only option OI intelligence; no broker calls or durable I/O.

The broker quote timestamp is evidence of observation, not the exchange's
independent OI publication clock. All changes are *observed* changes.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import date
from typing import Iterable

from ..nse_fno_session import NSEFnoSessionPolicy
from .data_adapter import contract_identity
from .models import OptionObservation

MINUTE_NS = 60_000_000_000
WINDOWS = (1, 3, 5, 15)


@dataclass
class _ContractOI:
    first_oi: int
    first_ns: int
    current_oi: int
    observed_ns: int
    peak_oi: int
    low_oi: int
    changed_ns: int | None = None
    conflicts: int = 0
    current_stamp_conflicted: bool = False
    # At most one last observed value per minute plus a boundary bucket.
    buckets: deque = field(default_factory=lambda: deque(maxlen=17))

    @classmethod
    def from_observation(cls, value: int, stamp: int):
        out = cls(value, stamp, value, stamp, value, value)
        out.buckets.append((stamp, value))
        return out

    def observe(self, value: int, stamp: int) -> str:
        if stamp < self.observed_ns:
            return "OUT_OF_ORDER"
        if stamp == self.observed_ns:
            if value != self.current_oi:
                self.conflicts += 1
                self.current_stamp_conflicted = True
                return "CONFLICTING_TIMESTAMP"
            return "CONFLICTING_TIMESTAMP" if self.current_stamp_conflicted else "REPEATED_OBSERVATION"
        if value != self.current_oi:
            self.changed_ns = stamp
        self.current_oi, self.observed_ns = value, stamp
        self.current_stamp_conflicted = False
        self.peak_oi = max(self.peak_oi, value)
        self.low_oi = min(self.low_oi, value)
        if self.buckets and self.buckets[-1][0] // MINUTE_NS == stamp // MINUTE_NS:
            self.buckets[-1] = (stamp, value)
        else:
            self.buckets.append((stamp, value))
        return "OBSERVED"


@dataclass
class _IndexSession:
    day: str
    end_ns: int
    previous_day: str | None
    previous: dict = field(default_factory=dict)
    contracts: dict = field(default_factory=dict)


class OISessionMemory:
    """Bounded in-process session memory. No signal or order authority.

    Only exact contracts in the observed active roster are compared. Retired
    contracts are retained in memory for a same-session return, up to the cap.
    Cross-process durable persistence is intentionally not implied.
    """

    def __init__(self, *, capacity_per_index: int = 512,
                 session_policy: NSEFnoSessionPolicy | None = None):
        if capacity_per_index < 48:
            raise ValueError("OI memory capacity must support the active roster")
        self.capacity = capacity_per_index
        self.policy = session_policy or NSEFnoSessionPolicy()
        self.sessions: dict[str, _IndexSession] = {}

    @staticmethod
    def _window(reference: _ContractOI, minutes: int, now_ns: int) -> dict:
        # A held OI value may be carried in later quotes. The observation
        # interval is not evidence of an exchange update or order direction.
        if reference.current_stamp_conflicted:
            return {"status": "AMBIGUOUS_OBSERVATION", "change": None,
                    "observed_velocity_per_minute": None}
        cutoff = now_ns - minutes * MINUTE_NS
        baseline = next(((stamp, value) for stamp, value in reversed(reference.buckets)
                         if stamp <= cutoff), None)
        if (baseline is None or cutoff - baseline[0] > MINUTE_NS
                or reference.observed_ns <= cutoff
                or now_ns - reference.observed_ns > MINUTE_NS):
            return {"status": "INSUFFICIENT_OBSERVATION_COVERAGE", "change": None,
                    "observed_velocity_per_minute": None}
        elapsed_minutes = (reference.observed_ns - baseline[0]) / MINUTE_NS
        change = reference.current_oi - baseline[1]
        return {"status": "OBSERVED_CHANGE" if change else "NO_OBSERVED_CHANGE",
                "change": change, "observed_velocity_per_minute": change / elapsed_minutes,
                "elapsed_minutes": elapsed_minutes, "baseline_observed_at_ns": baseline[0]}

    def observe(self, underlying: str, rows: Iterable[OptionObservation], *,
                window: tuple[str, int, int] | None, now_ns: int) -> dict:
        base = {"authorization": "OBSERVATION_ONLY", "persistence": "PROCESS_MEMORY_ONLY",
                "oi_source_provenance": "QUOTE_CARRIED_NOT_EXCHANGE_OI_CLOCK", "contracts": []}
        if underlying not in {"NIFTY", "BANKNIFTY"} or window is None:
            return {**base, "status": "OUTSIDE_SESSION"}
        day, start, end = window
        if not start <= now_ns < end:
            return {**base, "status": "OUTSIDE_SESSION"}
        old = self.sessions.get(underlying)
        if old is not None and day < old.day:
            return {**base, "status": "OUT_OF_ORDER_SESSION"}
        if old is None or old.day != day:
            previous_day = self.policy.previous_session_date(date.fromisoformat(day))
            previous = {}
            if old is not None and old.day == previous_day:
                # Last observed near close is explicitly NOT official EOD OI.
                previous = {key: (state.current_oi, state.observed_ns)
                            for key, state in old.contracts.items()
                            if not state.current_stamp_conflicted
                            and old.end_ns-5*MINUTE_NS <= state.observed_ns < old.end_ns}
            old = self.sessions[underlying] = _IndexSession(day, end, previous_day, previous)
        result = []
        rejected = 0
        for row in rows:
            if row.underlying != underlying or row.option_type not in {"CE", "PE"}:
                continue
            key = contract_identity(row)
            stamp, value = row.oi_timestamp_ns, row.oi
            if (type(stamp) is not int or type(value) is not int or value < 0
                    or not start <= stamp <= row.source_timestamp_ns <= now_ns):
                rejected += 1
                continue
            state = old.contracts.get(key)
            if state is None:
                if len(old.contracts) >= self.capacity:
                    rejected += 1
                    continue
                old.contracts[key] = state = _ContractOI.from_observation(value, stamp)
                status = "FIRST_OBSERVATION"
            else:
                status = state.observe(value, stamp)
            baseline = old.previous.get(key)
            baseline_oi = baseline[0] if baseline is not None else None
            delta = state.current_oi - baseline_oi if baseline_oi is not None else None
            result.append({
                "token": row.token, "expiry": row.expiry, "strike": row.strike,
                "option_type": row.option_type, "observation_status": status,
                "current_oi": state.current_oi, "first_observed_oi": state.first_oi,
                "first_observed_at_ns": state.first_ns, "oi_observed_at_ns": state.observed_ns,
                "oi_changed_observed_at_ns": state.changed_ns, "timestamp_conflicts": state.conflicts,
                "intraday_peak_oi": state.peak_oi, "intraday_low_oi": state.low_oi,
                "intraday_change": state.current_oi - state.first_oi,
                "change_from_peak": state.current_oi - state.peak_oi,
                "previous_session_oi": baseline_oi,
                "previous_session_observed_at_ns": baseline[1] if baseline else None,
                "previous_session_status": "NEAR_CLOSE_OBSERVED" if baseline else "UNKNOWN",
                "change_from_previous_session": delta,
                "change_from_previous_session_pct": (100*delta/baseline_oi
                    if delta is not None and baseline_oi else None),
                "windows": {f"{minutes}m": self._window(state, minutes, now_ns) for minutes in WINDOWS},
            })
        # Rank only currently observed contracts by an explicitly covered
        # five-minute window. No claim of institutional intent or wall migration
        # from a changing roster, and no magnitude-based alert gate.
        rankings = {}
        for side in ("CE", "PE"):
            eligible = [item for item in result if item["option_type"] == side
                        and item["observation_status"] not in {"CONFLICTING_TIMESTAMP", "OUT_OF_ORDER"}]
            ranked = [item for item in eligible if item["windows"]["5m"]["change"] is not None]
            def compact(item):
                return {"token": item["token"], "strike": item["strike"], "expiry": item["expiry"],
                        "observed_change_5m": item["windows"]["5m"]["change"],
                        "current_oi": item["current_oi"]}
            rankings[side] = {
                "highest_current_oi": compact(max(eligible, key=lambda item: item["current_oi"])) if eligible else None,
                "largest_observed_buildup_5m": [compact(item) for item in sorted(
                    (item for item in ranked if item["windows"]["5m"]["change"] > 0),
                    key=lambda item: -item["windows"]["5m"]["change"])[:3]],
                "largest_observed_unwinding_5m": [compact(item) for item in sorted(
                    (item for item in ranked if item["windows"]["5m"]["change"] < 0),
                    key=lambda item: item["windows"]["5m"]["change"])[:3]]}
        return {**base, "status": "OBSERVING", "session": day,
                "previous_session": old.previous_day, "retained_contracts": len(old.contracts),
                "rejected_observations": rejected, "contracts": result, "rankings": rankings}
