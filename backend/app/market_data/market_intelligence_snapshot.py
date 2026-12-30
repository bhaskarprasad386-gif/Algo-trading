"""Immutable, opt-in market-intelligence snapshots.

The builder consumes pure, prevalidated observation and OI evidence. It never
calls the broker, recorder, scanners, Telegram, disk, replay or order services.
All evidence is tagged by exact instrument identity and snapshot version.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from .market_intelligence_candles import CandleProjection, project_candles
from .market_intelligence_observation import (
    ObservationSnapshot, RollingMarketObservation,
)
from .market_intelligence_previous_session import (
    ContractIdentity, OIReferenceComparison, PreviousSessionOIReferences,
)
from .market_intelligence_zones import (
    FuturesZoneEvidence, StrikeOILevel, futures_zone_from_change,
)

from .market_intelligence_windows import (
    WINDOWS, WindowPressure, ClosedCandleIndicators, window_pressure, closed_indicators,
)

SCHEMA_VERSION = 1


@dataclass(frozen=True, slots=True)
class MarketIntelligenceSnapshot:
    schema_version: int
    revision: int
    underlying: str
    contract: ContractIdentity
    as_of_ns: int
    observation: ObservationSnapshot
    candles_1m: CandleProjection
    candles_5m: CandleProjection
    previous_session_oi: OIReferenceComparison | None
    futures_zones: tuple[FuturesZoneEvidence, ...]
    option_strike_oi: tuple[StrikeOILevel, ...]
    status: str
    authorization: str = "OBSERVATION_ONLY_NO_SIGNAL_AUTHORITY"
    option_contracts: tuple[ContractIdentity, ...] = ()
    windows: tuple[WindowPressure, ...] = ()
    closed_indicators: tuple[ClosedCandleIndicators, ...] = ()


class MarketIntelligencePublisher:
    """Single-owner publisher. Published objects are deeply immutable values.

    Revisions are monotonic for this publisher instance. Callers must persist
    or distribute snapshots using their own nonblocking transport if needed.
    """

    def __init__(self, *, underlying: str, contract: ContractIdentity) -> None:
        if underlying not in {"NIFTY", "BANKNIFTY"} or contract.underlying != underlying:
            raise ValueError("underlying/contract mismatch")
        self.underlying = underlying
        self.contract = contract
        self._revision = 0
        self._last_as_of_ns: int | None = None

    def publish(self, *, observations: RollingMarketObservation,
                now_ns: int,
                previous_session: PreviousSessionOIReferences | None = None,
                option_strikes: tuple[StrikeOILevel, ...] = (),
                option_contracts: tuple[ContractIdentity, ...] = ()) -> MarketIntelligenceSnapshot:
        if type(now_ns) is not int or now_ns <= 0:
            raise ValueError("snapshot timestamp must be positive integer nanoseconds")
        if self._last_as_of_ns is not None and now_ns <= self._last_as_of_ns:
            raise ValueError("snapshot time must advance")
        if any(not isinstance(item, StrikeOILevel) or item.underlying != self.underlying
               or item.option_type not in {"CE", "PE"}
               or type(item.previous_timestamp_ns) is not int
               or type(item.current_timestamp_ns) is not int
               or not 0 < item.previous_timestamp_ns < item.current_timestamp_ns <= now_ns
               or type(item.previous_oi) is not int or item.previous_oi < 0
               or type(item.current_oi) is not int or item.current_oi < 0
               or item.delta != item.current_oi - item.previous_oi
               for item in option_strikes):
            raise ValueError("invalid option strike evidence")
        # The live resolver, not the futures expiry or calendar guesses, must
        # supply the active option roster. No roster means no IV readiness.
        if any(not isinstance(contract, ContractIdentity)
               or contract.underlying != self.underlying
               or contract.instrument_kind != "OPTION"
               for contract in option_contracts):
            raise ValueError("invalid option contract roster")
        if (len({contract.expiry for contract in option_contracts}) > 1
                or len({contract.token for contract in option_contracts}) != len(option_contracts)
                or len({(contract.strike, contract.option_type)
                        for contract in option_contracts}) != len(option_contracts)):
            raise ValueError("ambiguous option contract roster")
        observed = observations.snapshot(now_ns)
        one = project_candles(observed.observations, now_ns=now_ns, interval_minutes=1)
        five = project_candles(observed.observations, now_ns=now_ns, interval_minutes=5)
        previous = None
        if previous_session is not None:
            if not isinstance(previous_session.session_day, date):
                raise ValueError("invalid previous session")
            previous = previous_session.compare(
                self.contract, current_oi=observed.last_oi,
                current_oi_timestamp_ns=observed.last_oi_timestamp_ns,
                now_ns=now_ns)
        zones = ()
        if self.contract.instrument_kind == "FUTURE" and observed.eligible:
            zones = tuple(zone for change in observed.oi_changes
                          if (zone := futures_zone_from_change(
                              underlying=self.underlying,
                              contract_token=self.contract.token,
                              expiry=self.contract.expiry,
                              observations=observed.observations,
                              oi_change=change)) is not None)
        # A time-closed candle may still be sparse; do not publish READY
        # until both latest completed 1m/5m candles have usable coverage.
        latest_candles_continuous = (
            bool(one.completed) and one.completed[-1].quality == "CONTINUOUS"
            and bool(five.completed) and five.completed[-1].quality == "CONTINUOUS"
            and 0 <= now_ns - one.completed[-1].end_ns <= 60_000_000_000
            and 0 <= now_ns - five.completed[-1].end_ns <= 300_000_000_000
        )
        status = ("READY" if observed.eligible and one.eligible_5m
                  and five.eligible_5m and latest_candles_continuous
                  else observed.status if observed.status != "READY"
                  else "INCOMPLETE_CANDLES")
        self._revision += 1
        self._last_as_of_ns = now_ns
        return MarketIntelligenceSnapshot(
            SCHEMA_VERSION, self._revision, self.underlying, self.contract, now_ns,
            observed, one, five, previous, zones, tuple(option_strikes), status,
            option_contracts=tuple(option_contracts),
            windows=tuple(window_pressure(observed, minutes) for minutes in WINDOWS),
            closed_indicators=(closed_indicators(one), closed_indicators(five)))

