"""Expiry-specific secondary pricing confirmation, never an arbitrage scanner."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from math import isfinite

from .market_intelligence_previous_session import ContractIdentity

SECOND_NS = 1_000_000_000


@dataclass(frozen=True, slots=True)
class ExecutableQuote:
    contract: ContractIdentity
    timestamp_ns: int
    bid: float
    ask: float

    def usable(self, now_ns: int, *, age_ns: int, max_relative_spread: float) -> bool:
        return (type(self.timestamp_ns) is int and 0 <= now_ns - self.timestamp_ns <= age_ns
                and all(type(x) in (int, float) and isfinite(x) for x in (self.bid, self.ask))
                and 0 < self.bid <= self.ask
                and (self.ask - self.bid) / ((self.ask + self.bid) / 2) <= max_relative_spread)


@dataclass(frozen=True, slots=True)
class SyntheticForwardEvidence:
    status: str
    synthetic_bid: float | None = None
    synthetic_ask: float | None = None
    basis_low: float | None = None
    basis_high: float | None = None


def synthetic_forward(call: ExecutableQuote, put: ExecutableQuote, future: ExecutableQuote, *,
                      now_ns: int, max_relative_spread: float, max_age_ns: int = SECOND_NS,
                      max_alignment_ns: int = SECOND_NS) -> SyntheticForwardEvidence:
    """Executable interval K+C_bid-P_ask through K+C_ask-P_bid.
    
    No comparison to an actual future of another expiry. Carry/dividend
    assumptions are deliberately not invented; this is secondary evidence.
    """
    if (type(now_ns) is not int or now_ns <= 0
            or type(max_age_ns) is not int or max_age_ns <= 0
            or type(max_alignment_ns) is not int or max_alignment_ns <= 0
            or type(max_relative_spread) not in (float, int)
            or not isfinite(max_relative_spread) or not 0 < max_relative_spread < 1):
        raise ValueError("invalid quote policy")
    a, b, c = call.contract, put.contract, future.contract
    if (a.instrument_kind != "OPTION" or b.instrument_kind != "OPTION"
            or c.instrument_kind != "FUTURE" or a.option_type != "CE" or b.option_type != "PE"
            or a.strike != b.strike or len({a.underlying, b.underlying, c.underlying}) != 1
            or len({a.expiry, b.expiry, c.expiry}) != 1 or a.token == b.token):
        return SyntheticForwardEvidence("CONTRACT_OR_EXPIRY_MISMATCH")
    if not all(quote.usable(now_ns, age_ns=max_age_ns, max_relative_spread=max_relative_spread)
               for quote in (call, put, future)):
        return SyntheticForwardEvidence("STALE_OR_NONEXECUTABLE_QUOTE")
    times = (call.timestamp_ns, put.timestamp_ns, future.timestamp_ns)
    if max(times) - min(times) > max_alignment_ns:
        return SyntheticForwardEvidence("UNALIGNED_QUOTES")
    low = a.strike + call.bid - put.ask
    high = a.strike + call.ask - put.bid
    return SyntheticForwardEvidence("SECONDARY_ONLY_UNADJUSTED_CARRY", low, high,
                                    low - future.ask, high - future.bid)


def expiry_context(*, session_day: date, option_expiry: date) -> str:
    """Calendar DTE from resolved actual option expiry; no guessed weekly date."""
    if type(session_day) is not date or type(option_expiry) is not date:
        raise ValueError("resolved session and expiry dates required")
    dte = (option_expiry - session_day).days
    if dte < 0:
        return "EXPIRED"
    return "EXPIRY_SENSITIVE" if dte <= 1 else "REGULAR"


@dataclass(frozen=True, slots=True)
class NativeIVObservation:
    contract: ContractIdentity
    timestamp_ns: int
    iv: float
    premium: float
    source: str


@dataclass(frozen=True, slots=True)
class PairedIVContext:
    status: str
    ce_iv_change: float | None = None
    pe_iv_change: float | None = None
    straddle_premium_change: float | None = None
    elapsed_ns: int | None = None


def paired_native_iv(previous_call: NativeIVObservation, previous_put: NativeIVObservation,
                     call: NativeIVObservation, put: NativeIVObservation, *, now_ns: int,
                     session_day: date, option_expiry: date, max_age_ns: int,
                     max_pair_skew_ns: int, max_interval_ns: int) -> PairedIVContext:
    """Measure native CE/PE IV and premium changes, never infer directional
    pressure from premium decay alone. Near-expiry context requires the
    scanner's independently validated decay/Greeks policy.
    """
    if (type(now_ns) is not int or now_ns <= 0
            or any(type(x) is not int or x <= 0
                   for x in (max_age_ns, max_pair_skew_ns, max_interval_ns))):
        raise ValueError("invalid native IV timing policy")
    if (previous_call.contract != call.contract or previous_put.contract != put.contract
            or call.contract.option_type != "CE" or put.contract.option_type != "PE"
            or call.contract.underlying != put.contract.underlying
            or call.contract.expiry != put.contract.expiry
            or call.contract.expiry != option_expiry.isoformat()
            or call.contract.strike != put.contract.strike):
        return PairedIVContext("CONTRACT_MISMATCH")
    rows = (previous_call, previous_put, call, put)
    if any(row.source != "BROKER_NATIVE_IV" or type(row.timestamp_ns) is not int
           or not 0 < row.timestamp_ns <= now_ns
           or any(type(v) not in (int, float) or not isfinite(v) or v <= 0
                  for v in (row.iv, row.premium)) for row in rows):
        return PairedIVContext("UNVERIFIED_NATIVE_IV")
    if (not 0 < call.timestamp_ns - previous_call.timestamp_ns <= max_interval_ns
            or not 0 < put.timestamp_ns - previous_put.timestamp_ns <= max_interval_ns
            or abs(call.timestamp_ns - put.timestamp_ns) > max_pair_skew_ns
            or abs(previous_call.timestamp_ns - previous_put.timestamp_ns) > max_pair_skew_ns
            or now_ns - min(call.timestamp_ns, put.timestamp_ns) > max_age_ns):
        return PairedIVContext("STALE_OR_UNALIGNED_IV")
    context = expiry_context(session_day=session_day, option_expiry=option_expiry)
    if context == "EXPIRED":
        return PairedIVContext("EXPIRED")
    return PairedIVContext(
        "EXPIRY_DECAY_CONFIRMATION_REQUIRED" if context == "EXPIRY_SENSITIVE"
        else "SECONDARY_NATIVE_IV_CHANGE",
        call.iv - previous_call.iv, put.iv - previous_put.iv,
        call.premium + put.premium - previous_call.premium - previous_put.premium,
        max(call.timestamp_ns, put.timestamp_ns) - max(previous_call.timestamp_ns, previous_put.timestamp_ns))
