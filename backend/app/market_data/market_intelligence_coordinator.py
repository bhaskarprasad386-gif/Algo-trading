"""Single-owner market-intelligence state, designed for a separate live lane.

No new websocket, recorder subscription, replay, scheduler, orders or Telegram
calls. The owner explicitly supplies a current resolver roster and generation.
This module does not register on an ACK-dependent delivery lane.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from math import isfinite

from .market_intelligence_observation import Observation, RollingMarketObservation
from .market_intelligence_previous_session import ContractIdentity, PreviousSessionOIReferences
from .market_intelligence_snapshot import MarketIntelligencePublisher, MarketIntelligenceSnapshot
from .market_intelligence_zones import StrikeOILevel, strike_oi_change

SECOND = 1_000_000_000


@dataclass(frozen=True, slots=True)
class IntelligenceRoster:
    session_day: date
    generation: int
    future: ContractIdentity
    options: tuple[ContractIdentity, ...]

    def __post_init__(self) -> None:
        if (type(self.session_day) is not date or type(self.generation) is not int
                or self.generation <= 0 or self.future.instrument_kind != "FUTURE"
                or len(self.options) > (26 if self.future.underlying == "NIFTY" else 22)
                or any(c.underlying != self.future.underlying or c.instrument_kind != "OPTION"
                       for c in self.options)
                or len({c.expiry for c in self.options}) > 1
                or len({c.token for c in self.options}) != len(self.options)
                or len({(c.strike,c.option_type) for c in self.options}) != len(self.options)):
            raise ValueError("invalid locked contract roster")
        if self.options:
            by_strike: dict[float, set[str]] = {}
            for contract in self.options:
                by_strike.setdefault(contract.strike, set()).add(contract.option_type)
            if any(sides != {"CE","PE"} for sides in by_strike.values()):
                raise ValueError("active option roster must contain matched CE/PE pairs")


def observation_from_record(record, contract: ContractIdentity, *, oi_source_ns: int | None = None) -> Observation | None:
    """Normalize existing canonical record without fabricating source OI time.

    The canonical SmartAPI record has quote exchange time but no dedicated OI
    timestamp field. An explicitly validated OI observation timestamp may be
    supplied by the broker adapter; quote time alone is not proof of OI cadence.
    """
    instrument = record.instrument
    kind = getattr(record.instrument_type, "value", record.instrument_type)
    side = getattr(record.option_type, "value", record.option_type)
    if (str(instrument.token) != contract.token or str(instrument.exchange) != contract.exchange
            or record.underlying != contract.underlying or str(record.expiry) != contract.expiry
            or str(kind).upper() != contract.instrument_kind
            or record.strike != contract.strike or side != contract.option_type
            or type(record.exchange_timestamp_ns) is not int or record.exchange_timestamp_ns <= 0
            or type(record.ltp) not in (int,float) or not isfinite(record.ltp) or record.ltp <= 0):
        return None
    return Observation(record.exchange_timestamp_ns, record.ltp, record.volume, record.oi,
                       oi_source_ns, record.bid, record.ask, record.bid_qty, record.ask_qty)


class LiveMarketIntelligence:
    """One locked instrument family; immutable latest snapshot at caller cadence."""
    def __init__(self, roster: IntelligenceRoster, *, oi_max_age_ns: int = 300*SECOND,
                 oi_max_interval_ns: int = 300*SECOND, max_future_events: int = 100_000,
                 max_option_events: int = 100_000):
        self.roster = roster
        self._policy = dict(oi_max_age_ns=oi_max_age_ns, oi_max_interval_ns=oi_max_interval_ns)
        self._max_future_events, self._max_option_events = max_future_events, max_option_events
        self._future = RollingMarketObservation(max_events=max_future_events, **self._policy)
        self._publisher = MarketIntelligencePublisher(underlying=roster.future.underlying, contract=roster.future)
        self._options = {contract: RollingMarketObservation(max_events=max_option_events, **self._policy)
                         for contract in roster.options}
        self._last_option: dict[ContractIdentity, tuple[int,int]] = {}
        self._option_changes: dict[ContractIdentity, StrikeOILevel] = {}
        self._option_source: dict[ContractIdentity,int] = {}
        self._fenced = False
        self._latest_source_ns = 0
        self.rejected = 0

    def reconfigure_options(self, roster: IntelligenceRoster) -> None:
        """ATM rotation retains continuous futures evidence; retire only changed options."""
        if (roster.future != self.roster.future or roster.session_day != self.roster.session_day
                or roster.generation != self.roster.generation):
            raise ValueError("new futures identity needs fresh coordinator")
        self._options = {c: self._options.get(c) or RollingMarketObservation(
            max_events=self._max_option_events, **self._policy) for c in roster.options}
        self._last_option = {c:v for c,v in self._last_option.items() if c in self._options}
        self._option_changes = {c:v for c,v in self._option_changes.items() if c in self._options}
        self._option_source = {c:v for c,v in self._option_source.items() if c in self._options}
        self.roster = roster

    def mark_gap(self) -> None:
        """Owner calls on explicit delivery/queue gaps; reset requires fresh roster."""
        self._fenced = True

    def accept(self, contract: ContractIdentity, row: Observation, *, generation: int,
               session_day: date) -> bool:
        if (self._fenced or generation != self.roster.generation
                or session_day != self.roster.session_day
                or (contract != self.roster.future and contract not in self._options)):
            self.rejected += 1
            return False
        if contract == self.roster.future:
            accepted = self._future.observe(row)
        else:
            state = self._options[contract]
            if (not isinstance(row, Observation) or type(row.timestamp_ns) is not int
                    or row.timestamp_ns <= self._option_source.get(contract,0)):
                self.rejected += 1
                return False
            if row.oi_timestamp_ns is None:
                # No trusted OI timing; option quote/premium carried by the
                # owner separately. Do not fill a 60m OI journal with it.
                self._option_source[contract] = row.timestamp_ns
                self._latest_source_ns = max(self._latest_source_ns,row.timestamp_ns)
                return True
            accepted = state.observe(row)
            if accepted:
                self._option_source[contract] = row.timestamp_ns
            if accepted:
                trusted = state.trusted_oi(row.timestamp_ns)
                if state.degraded:
                    self._option_changes.pop(contract, None)
                    self._last_option.pop(contract, None)
                elif trusted is not None:
                    previous = self._last_option.get(contract)
                    stamp, oi = trusted
                    if previous is not None and stamp > previous[0] and oi != previous[1]:
                        if stamp - previous[0] <= self._policy["oi_max_interval_ns"]:
                            change = strike_oi_change(
                                underlying=contract.underlying, expiry=contract.expiry,
                                strike=contract.strike, option_type=contract.option_type,
                                token=contract.token, previous_oi=previous[1], current_oi=oi,
                                previous_timestamp_ns=previous[0], current_timestamp_ns=stamp)
                            if change is not None:
                                self._option_changes[contract] = change
                        else:
                            self._option_changes.pop(contract, None)
                    if previous is None or stamp > previous[0]:
                        self._last_option[contract] = (stamp, oi)
        if not accepted:
            self.rejected += 1
        else:
            self._latest_source_ns = max(self._latest_source_ns, row.timestamp_ns)
        return accepted

    def publish(self, *, now_ns: int, previous_session: PreviousSessionOIReferences | None = None,
                expected_previous_session: date | None = None) -> MarketIntelligenceSnapshot:
        if self._fenced:
            raise RuntimeError("intelligence delivery fenced; rebuild fresh state")
        if type(now_ns) is not int or now_ns < self._latest_source_ns:
            raise ValueError("snapshot cannot precede admitted source events")
        if previous_session is not None and (
                expected_previous_session is None
                or previous_session.session_day != expected_previous_session
                or expected_previous_session >= self.roster.session_day):
            raise ValueError("calendar-resolved previous session must match reference")
        strikes = tuple(change for change in self._option_changes.values()
                        if 0 <= now_ns - change.current_timestamp_ns <= self._policy["oi_max_age_ns"])
        return self._publisher.publish(observations=self._future, now_ns=now_ns,
                                       previous_session=previous_session, option_strikes=strikes,
                                       option_contracts=self.roster.options)
