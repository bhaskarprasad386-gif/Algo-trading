"""Read-only, scanner-specific views over one shared intelligence snapshot.

Adapters cannot authorize PRE-ARM, EARLY_ENTRY, Telegram or orders. They expose
provenance and readiness for future integration with existing scanner engines.
"""
from __future__ import annotations

from dataclasses import dataclass

from .market_intelligence_snapshot import MarketIntelligenceSnapshot, SCHEMA_VERSION
from .market_intelligence_candles import CandleProjection
from .market_intelligence_observation import MAX_WINDOW_NS, ObservationSnapshot

SCANNERS = frozenset({"VPT_X", "EARLY_IMPULSE_PRO", "VOLATILITY_PULSE_PRO"})


@dataclass(frozen=True, slots=True)
class ScannerIntelligenceView:
    scanner: str
    underlying: str
    snapshot_revision: int
    snapshot_as_of_ns: int
    status: str
    authorization: str
    evidence: tuple[str, ...]
    missing: tuple[str, ...]
    candles_1m: CandleProjection
    candles_5m: CandleProjection
    rolling_60m: ObservationSnapshot
    observation_window_ns: int
    observation_coverage_ns: int
    observation_full_60m: bool


def adapt_for_scanner(snapshot: MarketIntelligenceSnapshot, scanner: str, *,
                      now_ns: int, maximum_age_ns: int = 5_000_000_000) -> ScannerIntelligenceView:
    """Fail closed on stale/mismatched snapshots; no directional inference."""
    if scanner not in SCANNERS:
        raise ValueError("unsupported scanner")
    if type(now_ns) is not int or now_ns <= 0:
        raise ValueError("invalid current timestamp")
    if type(maximum_age_ns) is not int or maximum_age_ns <= 0:
        raise ValueError("invalid maximum snapshot age")
    if (not isinstance(snapshot, MarketIntelligenceSnapshot)
            or snapshot.schema_version != SCHEMA_VERSION
            or snapshot.underlying not in {"NIFTY", "BANKNIFTY"}
            or snapshot.contract.underlying != snapshot.underlying):
        raise ValueError("invalid market intelligence snapshot")
    missing: list[str] = []
    evidence: list[str] = []
    if not 0 <= now_ns - snapshot.as_of_ns <= maximum_age_ns:
        missing.append("FRESH_SHARED_SNAPSHOT")
    if snapshot.observation.as_of_ns != snapshot.as_of_ns:
        missing.append("OBSERVATION_TIMESTAMP_MISMATCH")
    if snapshot.candles_1m.as_of_ns != snapshot.as_of_ns or snapshot.candles_1m.interval_minutes != 1:
        missing.append("INVALID_1M_PROJECTION")
    if snapshot.candles_5m.as_of_ns != snapshot.as_of_ns or snapshot.candles_5m.interval_minutes != 5:
        missing.append("INVALID_5M_PROJECTION")
    if snapshot.status != "READY" or not snapshot.observation.eligible:
        missing.append("VALID_5M_OBSERVATION")
    if not snapshot.candles_1m.completed:
        missing.append("CLOSED_1M_CANDLE")
    elif (snapshot.candles_1m.completed[-1].quality != "CONTINUOUS"
          or not 0 <= now_ns - snapshot.candles_1m.completed[-1].end_ns <= 60_000_000_000):
        missing.append("CONTINUOUS_1M_CANDLE")
    else:
        evidence.append("CLOSED_1M_CANDLE")
    if not snapshot.candles_5m.completed:
        missing.append("CLOSED_5M_CANDLE")
    elif (snapshot.candles_5m.completed[-1].quality != "CONTINUOUS"
          or not 0 <= now_ns - snapshot.candles_5m.completed[-1].end_ns <= 300_000_000_000):
        missing.append("CONTINUOUS_5M_CANDLE")
    else:
        evidence.append("CLOSED_5M_CANDLE")
    # Zones are advisory and must match this exact futures contract.
    # A historical zone retained in the 60m window is not automatically
    # current positioning evidence for a live scanner.
    valid_futures_zones = tuple(
        zone for zone in snapshot.futures_zones
        if snapshot.contract.instrument_kind == "FUTURE"
        and zone.underlying == snapshot.underlying
        and zone.contract_token == snapshot.contract.token
        and zone.expiry == snapshot.contract.expiry
        and 0 <= now_ns - zone.last_seen_ns <= 60_000_000_000
        and zone.first_seen_ns <= zone.last_seen_ns
    )
    if scanner == "VPT_X":
        if not valid_futures_zones:
            missing.append("FUTURES_POSITIONING_ZONE")
        else:
            evidence.append("FUTURES_POSITIONING_ZONE")
    elif scanner == "EARLY_IMPULSE_PRO":
        if not valid_futures_zones:
            missing.append("FUTURES_OI_PRICE_ASSOCIATION")
        else:
            evidence.append("FUTURES_OI_PRICE_ASSOCIATION")
        if snapshot.previous_session_oi is None or snapshot.previous_session_oi.delta is None:
            missing.append("PREVIOUS_SESSION_OI_REFERENCE")
        else:
            evidence.append("PREVIOUS_SESSION_OI_REFERENCE")
    else:
        # Strike OI is advisory, never a substitute for native broker IV.
        # Reject cross-underlying, cross-expiry, stale or future-dated OI.
        active = {(contract.underlying, contract.expiry, contract.strike,
                   contract.option_type, contract.token)
                  for contract in snapshot.option_contracts
                  if contract.instrument_kind == "OPTION"}
        valid_strikes = tuple(item for item in snapshot.option_strike_oi
                              if item.underlying == snapshot.underlying
                              and (item.underlying, item.expiry, item.strike,
                                   item.option_type, item.token) in active
                              and item.delta == item.current_oi - item.previous_oi
                              and item.current_timestamp_ns <= snapshot.as_of_ns
                              and item.option_type in {"CE", "PE"}
                              and item.previous_timestamp_ns < item.current_timestamp_ns
                              and 0 <= now_ns - item.current_timestamp_ns <= 60_000_000_000)
        if not valid_strikes:
            missing.append("FRESH_MATCHED_STRIKE_OI_EVIDENCE")
        else:
            evidence.append("FRESH_MATCHED_STRIKE_OI_EVIDENCE")
        # Native IV is deliberately not synthesized from this snapshot.
        missing.append("BROKER_NATIVE_IV_EXTERNAL_CONFIRMATION")
    return ScannerIntelligenceView(
        scanner, snapshot.underlying, snapshot.revision, snapshot.as_of_ns,
        "INCOMPLETE" if missing else "OBSERVATION_READY",
        "OBSERVATION_ONLY_NO_SIGNAL_AUTHORITY", tuple(evidence), tuple(missing),
        snapshot.candles_1m, snapshot.candles_5m, snapshot.observation,
        MAX_WINDOW_NS, snapshot.observation.coverage_ns,
        snapshot.observation.coverage_ns >= MAX_WINDOW_NS)


def adapt_all(snapshot: MarketIntelligenceSnapshot, *,
              now_ns: int) -> tuple[ScannerIntelligenceView, ...]:
    return tuple(adapt_for_scanner(snapshot, name, now_ns=now_ns)
                 for name in ("VPT_X", "EARLY_IMPULSE_PRO", "VOLATILITY_PULSE_PRO"))

