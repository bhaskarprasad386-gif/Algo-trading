"""Observation-only option OI intelligence; no broker calls or durable I/O.

The broker quote timestamp is evidence of observation, not the exchange's
independent OI publication clock. All changes are *observed* changes.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import date
from math import isfinite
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
    last_conflicted_ns: int | None = None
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
                self.last_conflicted_ns = stamp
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
    # Roster tenure is deliberately reset on cold restore: until a new full
    # five-minute observation period exists, migration is UNKNOWN.
    stable_rosters: dict = field(default_factory=dict)
    coverage_gap_batches: int = 0
    last_roster_observed_ns: int | None = None


class OISessionMemory:
    """Bounded in-process session memory. No signal or order authority.

    Only exact contracts in the observed active roster are compared. Retired
    contracts are retained in memory for a same-session return, up to the cap.
    Export/restore is pure and bounded. The optional background lane owns
    all filesystem work; the calculator has no filesystem dependencies.
    """

    def __init__(self, *, capacity_per_index: int = 512,
                 session_policy: NSEFnoSessionPolicy | None = None):
        if not 48 <= capacity_per_index <= 512:
            raise ValueError("OI memory capacity must be between 48 and 512")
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
        if reference.last_conflicted_ns is not None and baseline[0] <= reference.last_conflicted_ns:
            return {"status": "AMBIGUOUS_OBSERVATION_HISTORY", "change": None,
                    "observed_velocity_per_minute": None}
        elapsed_minutes = (reference.observed_ns - baseline[0]) / MINUTE_NS
        change = reference.current_oi - baseline[1]
        return {"status": "OBSERVED_CHANGE" if change else "NO_OBSERVED_CHANGE",
                "change": change, "observed_velocity_per_minute": change / elapsed_minutes,
                "elapsed_minutes": elapsed_minutes, "baseline_observed_at_ns": baseline[0]}

    def observe(self, underlying: str, rows: Iterable[OptionObservation], *,
                window: tuple[str, int, int] | None, now_ns: int,
                roster_complete: bool = True) -> dict:
        base = {"authorization": "OBSERVATION_ONLY", "persistence": "PROCESS_MEMORY_ONLY",
                "oi_source_provenance": "QUOTE_CARRIED_NOT_EXCHANGE_OI_CLOCK", "contracts": []}
        if underlying not in {"NIFTY", "BANKNIFTY"} or window is None:
            return {**base, "status": "OUTSIDE_SESSION"}
        day, start, end = window
        if not start <= now_ns < end:
            return {**base, "status": "OUTSIDE_SESSION"}
        if self.policy.session_window_ns(date.fromisoformat(day)) != window:
            return {**base, "status": "UNVERIFIED_SESSION"}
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
                            if key[2] >= day and not state.current_stamp_conflicted
                            and old.end_ns-5*MINUTE_NS <= state.observed_ns < old.end_ns}
            old = self.sessions[underlying] = _IndexSession(day, end, previous_day, previous)
        rows = tuple(rows)
        result = []
        rejected = 0
        active = {side: frozenset(contract_identity(row) for row in rows
                    if row.underlying == underlying and row.option_type == side)
                  for side in ("CE", "PE")}
        # No claim of uninterrupted roster stability across an unobserved
        # minute, a process restart, a partial roster, or a backward clock.
        last_roster = old.last_roster_observed_ns
        if last_roster is None or not 0 <= now_ns-last_roster <= MINUTE_NS:
            old.stable_rosters.clear()
        old.last_roster_observed_ns = now_ns
        for side, roster in active.items():
            prior = old.stable_rosters.get(side)
            if not roster_complete or prior is None or prior[0] != roster or now_ns < prior[1]:
                old.stable_rosters[side] = (roster if roster_complete else frozenset(), now_ns)
        for row in rows:
            if row.underlying != underlying or row.option_type not in {"CE", "PE"}:
                continue
            key = contract_identity(row)
            try:
                _validated_identity(list(key), underlying, day)
            except (ValueError, TypeError, OverflowError):
                rejected += 1
                continue
            stamp, value = row.oi_timestamp_ns, row.oi
            if (type(stamp) is not int or not _oi_int(value)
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
            # A repeatedly carried OI value is not a fresh observation.
            # Apply the same one-minute coverage bound as the velocity windows
            # to the current wall ranking, while retaining the last-known level
            # and timestamps in per-contract diagnostics and checkpoint state.
            eligible = [item for item in result if item["option_type"] == side
                        and item["observation_status"] not in {"CONFLICTING_TIMESTAMP", "OUT_OF_ORDER"}
                        and 0 <= now_ns-item["oi_observed_at_ns"] <= MINUTE_NS]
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
        migration = {}
        for side, roster in active.items():
            stable_since = old.stable_rosters[side][1]
            eligible = [item for item in result if item["option_type"] == side
                        and item["observation_status"] not in {"CONFLICTING_TIMESTAMP", "OUT_OF_ORDER"}
                        and item["windows"]["5m"]["change"] is not None]
            # Compare the entire identical observed side roster, on one expiry.
            # Missing legs, new ATM windows, and ties are not directional evidence.
            migration[side] = {"status": "INSUFFICIENT_MATCHED_ROSTER",
                               "matched_contracts": len(eligible),
                               "stable_roster_since_ns": stable_since}
            if not roster_complete:
                migration[side]["status"] = "PARTIAL_ROSTER"
                continue
            if now_ns-stable_since < 5*MINUTE_NS:
                migration[side]["status"] = "ROSTER_WARMING"
                continue
            if (len(roster) < 2 or len(eligible) != len(roster)
                    or len({item["expiry"] for item in eligible}) != 1):
                continue
            prior_values = {item["strike"]: item["current_oi"]-item["windows"]["5m"]["change"]
                            for item in eligible}
            current_values = {item["strike"]: item["current_oi"] for item in eligible}
            if len(prior_values) != len(roster):
                continue
            prior_winners = [k for k, v in prior_values.items() if v == max(prior_values.values())]
            current_winners = [k for k, v in current_values.items() if v == max(current_values.values())]
            if len(prior_winners) != 1 or len(current_winners) != 1:
                migration[side]["status"] = "AMBIGUOUS_TIE"
                continue
            before, after = prior_winners[0], current_winners[0]
            migration[side].update(
                status="SHIFT_OBSERVED" if before != after else "UNCHANGED",
                expiry=eligible[0]["expiry"], from_strike=before, to_strike=after,
                from_strike_oi_change=current_values[before]-prior_values[before],
                to_strike_oi_change=current_values[after]-prior_values[after],
                strike_shift_points=after-before,
                observed_comparison_minutes_range=[
                    min(item["windows"]["5m"]["elapsed_minutes"] for item in eligible),
                    max(item["windows"]["5m"]["elapsed_minutes"] for item in eligible)],
                basis="MATCHED_OBSERVED_ROSTER_ENDPOINTS",
            )
        return {**base, "status": "OBSERVING", "session": day,
                "previous_session": old.previous_day, "retained_contracts": len(old.contracts),
                "rejected_observations": rejected, "contracts": result, "rankings": rankings,
                "wall_migration_5m": migration,
                "coverage_gap_batches": old.coverage_gap_batches,
                "roster_complete": roster_complete}

    def mark_gap(self, underlying: str, count: int) -> None:
        session = self.sessions.get(underlying)
        if session is not None and count > 0:
            session.coverage_gap_batches += count
            # Require a new stable observation period before wall migration.
            session.stable_rosters.clear()


    def export_state(self) -> dict:
        """Compact current + previous baseline only, not a raw tick archive."""
        return {"version": 1, "sessions": [
            {"underlying": underlying, "day": session.day, "end_ns": session.end_ns,
             "previous_day": session.previous_day,
             "coverage_gap_batches": session.coverage_gap_batches,
             "previous": [[list(key), value, stamp]
                          for key, (value, stamp) in session.previous.items()],
             "contracts": [[list(key), {
                 "first_oi": state.first_oi, "first_ns": state.first_ns,
                 "current_oi": state.current_oi, "observed_ns": state.observed_ns,
                 "peak_oi": state.peak_oi, "low_oi": state.low_oi,
                 "changed_ns": state.changed_ns, "conflicts": state.conflicts,
                 "last_conflicted_ns": state.last_conflicted_ns,
                 "current_stamp_conflicted": state.current_stamp_conflicted,
                 "buckets": list(state.buckets),
             }] for key, state in session.contracts.items()]}
            for underlying, session in self.sessions.items()]}

    def restore_state(self, payload: dict, *, now_ns: int) -> None:
        """Validate all persisted rows before replacing in-memory state.

        The checkpoint is advisory only. Bad schemas, future timestamps,
        invalid calendars, duplicate identities and cross-expiry rows never
        become valid baseline data. No partial restore on validation failure.
        """
        if not isinstance(payload, dict) or type(payload.get("version")) is not int or payload["version"] != 1:
            raise ValueError("unknown OI state schema")
        raw = payload.get("sessions")
        if not isinstance(raw, list) or len(raw) > 2:
            raise ValueError("invalid OI state index count")
        restored = {}
        for item in raw:
            underlying = item["underlying"]
            day = item["day"]
            if underlying not in {"NIFTY", "BANKNIFTY"} or underlying in restored:
                raise ValueError("invalid OI state underlying")
            window = self.policy.session_window_ns(date.fromisoformat(day))
            if window is None or window[2] != item["end_ns"] or window[1] > now_ns:
                raise ValueError("unverified or future OI state session")
            start, end = window[1:]
            previous_day = self.policy.previous_session_date(date.fromisoformat(day))
            if item["previous_day"] != previous_day:
                raise ValueError("unexpected baseline session")
            previous_window = self.policy.session_window_ns(date.fromisoformat(previous_day)) if previous_day else None
            session = _IndexSession(day, end, previous_day)
            gap_count = item["coverage_gap_batches"]
            if not _oi_int(gap_count):
                raise ValueError("invalid OI state gap count")
            session.coverage_gap_batches = gap_count
            previous, contracts = item["previous"], item["contracts"]
            if not isinstance(previous, list) or not isinstance(contracts, list) or max(len(previous), len(contracts)) > self.capacity:
                raise ValueError("OI state capacity exceeded")
            for identity, value, stamp in previous:
                key = _validated_identity(identity, underlying, day)
                if (key in session.previous or not _oi_int(value)
                        or previous_window is None or type(stamp) is not int
                        or not previous_window[2]-5*MINUTE_NS <= stamp < previous_window[2]):
                    raise ValueError("invalid previous session checkpoint")
                session.previous[key] = (value, stamp)
            for identity, values in contracts:
                key = _validated_identity(identity, underlying, day)
                if key in session.contracts:
                    raise ValueError("duplicate OI state identity")
                first, current, peak, low = (values[name] for name in ("first_oi", "current_oi", "peak_oi", "low_oi"))
                first_ns, stamp, changed = (values[name] for name in ("first_ns", "observed_ns", "changed_ns"))
                conflicts, ambiguous = values["conflicts"], values["current_stamp_conflicted"]
                conflicted_ns = values["last_conflicted_ns"]
                if (not all(_oi_int(x) for x in (first, current, peak, low, conflicts))
                        or not low <= min(first, current) <= max(first, current) <= peak
                        or type(first_ns) is not int or type(stamp) is not int
                        or not start <= first_ns <= stamp < end or stamp > now_ns
                        or (changed is not None and (type(changed) is not int or not first_ns < changed <= stamp))
                        or type(ambiguous) is not bool
                        or (conflicts == 0 and conflicted_ns is not None)
                        or (conflicts > 0 and (type(conflicted_ns) is not int or not first_ns <= conflicted_ns <= stamp))
                        or (ambiguous and (conflicts == 0 or conflicted_ns != stamp))):
                    raise ValueError("invalid OI state values")
                points = values["buckets"]
                if not isinstance(points, list) or not 1 <= len(points) <= 17:
                    raise ValueError("invalid OI window bucket count")
                validated = deque(maxlen=17)
                for point in points:
                    source, value = point
                    if (type(source) is not int or not first_ns <= source <= stamp
                            or not _oi_int(value) or not low <= value <= peak
                            or (validated and source//MINUTE_NS <= validated[-1][0]//MINUTE_NS)):
                        raise ValueError("invalid OI window point")
                    validated.append((source, value))
                if validated[-1] != (stamp, current):
                    raise ValueError("OI state final bucket mismatch")
                session.contracts[key] = _ContractOI(first, first_ns, current, stamp, peak, low,
                    changed_ns=changed, conflicts=conflicts, last_conflicted_ns=conflicted_ns,
                    current_stamp_conflicted=ambiguous,
                    buckets=validated)
            restored[underlying] = session
        self.sessions = restored


def _oi_int(value) -> bool:
    # Broker quantities and counters are non-negative integers in original
    # provider units; reject booleans and absurd/corrupt integer payloads.
    return type(value) is int and 0 <= value <= 2**63-1


def _validated_identity(value, underlying: str, day: str) -> tuple:
    if not isinstance(value, list) or len(value) != 5:
        raise ValueError("invalid OI contract identity")
    token, symbol, expiry, strike, side = value
    if (not isinstance(token, str) or not 0 < len(token) <= 128 or symbol != underlying
            or not isinstance(expiry, str) or date.fromisoformat(expiry).isoformat() != expiry
            or expiry < day or type(strike) not in (int, float) or not isfinite(strike)
            or strike <= 0 or side not in {"CE", "PE"}):
        raise ValueError("invalid OI contract identity")
    return token, symbol, expiry, float(strike), side
