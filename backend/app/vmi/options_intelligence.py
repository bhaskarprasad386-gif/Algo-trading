"""Recorded options, futures, and previous-day reference intelligence for VMI.

Invariants:
- NIFTY (weekly expiry, 50-pt strike step) and BANKNIFTY (monthly expiry, 100-pt step) only.
- Uses ONLY recorded snapshot observations; never subscribes to broker feeds or fabricates OI/IV.
- Explicitly distinguishes ATM-window PCR, available-strikes PCR, and full-chain PCR.
- Reports missing strikes and unavailable expiries truthfully.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Sequence

from app.vmi.data_quality import IST, RecordedTick, SECOND_NS
from app.vmi.indicators import (
    DerivativesMetrics,
    OptionStrikeObservation,
    compute_derivatives_metrics,
)

STRIKE_STEP: dict[str, float] = {
    "NIFTY": 50.0,
    "BANKNIFTY": 100.0,
}

EXPECTED_EXPIRY_TYPE: dict[str, str] = {
    "NIFTY": "WEEKLY",
    "BANKNIFTY": "MONTHLY",
}


@dataclass(frozen=True, slots=True)
class PreviousDayLevels:
    available: bool
    prev_day_date: str | None = None
    pdh: float | None = None
    pdl: float | None = None
    pdc: float | None = None


@dataclass(frozen=True, slots=True)
class OptionsIntelligenceSummary:
    available: bool
    instrument: str
    selected_expiry: str | None
    expiry_status: str  # "ACTIVE" | "UNAVAILABLE"
    expected_expiry_type: str
    atm_strike: float | None
    atm_window_strikes_expected: int
    atm_window_strikes_paired: int
    missing_strikes: tuple[float, ...]
    atm_window_pcr: float | None
    available_strikes_pcr: float | None
    full_chain_pcr: float | None
    pcr_scope: str  # "FULL_CHAIN" | "ATM_WINDOW_PARTIAL" | "AVAILABLE_STRIKES_ONLY" | "NONE"
    call_oi_wall: float | None
    put_oi_wall: float | None
    futures_price: float | None
    futures_oi: int | None
    spot_futures_basis: float | None
    limitations: tuple[str, ...] = ()


def _parse_expiry_date(raw: str | None) -> date | None:
    if not raw:
        return None
    s = raw.strip().upper()
    for fmt in ("%Y-%m-%d", "%d%b%Y", "%d-%b-%Y", "%d/%m/%Y"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def select_authoritative_expiry(
    instrument: str,
    option_ticks: Sequence[RecordedTick],
    now_ns: int,
) -> tuple[str | None, str]:
    """Select active weekly (NIFTY) or monthly (BANKNIFTY) expiry from recorded ticks."""
    expected_type = EXPECTED_EXPIRY_TYPE.get(instrument, "WEEKLY")
    today_ist = datetime.fromtimestamp(now_ns / SECOND_NS, tz=IST).date()

    candidates: dict[str, tuple[date | None, str | None]] = {}
    for t in option_ticks:
        if t.expiry:
            exp_key = t.expiry.strip().upper()
            if exp_key not in candidates:
                candidates[exp_key] = (_parse_expiry_date(exp_key), t.expiry_type)

    if not candidates:
        return None, "UNAVAILABLE"

    # Filter out expired contracts when date is parseable
    active: list[tuple[str, date | None, str | None]] = []
    for exp_key, (parsed_d, exp_type) in candidates.items():
        if parsed_d is not None and parsed_d < today_ist:
            continue
        active.append((exp_key, parsed_d, exp_type))

    if not active:
        return None, "UNAVAILABLE"

    # Prefer matching expiry_type (WEEKLY for NIFTY, MONTHLY for BANKNIFTY)
    preferred = [c for c in active if (c[2] or "").upper() == expected_type]
    pool = preferred if preferred else active
    pool.sort(key=lambda c: (c[1] is None, c[1] or date.max, c[0]))
    return pool[0][0], "ACTIVE"


def compute_previous_day_levels(
    spot_ticks: Sequence[RecordedTick],
    *,
    now_ns: int,
) -> PreviousDayLevels:
    """Compute PDH/PDL/PDC from the most recent recorded trading day before today (IST)."""
    if not spot_ticks:
        return PreviousDayLevels(available=False)
    today_ist = datetime.fromtimestamp(now_ns / SECOND_NS, tz=IST).date()
    by_day: dict[date, list[RecordedTick]] = {}
    for t in spot_ticks:
        if t.timestamp_ns <= 0 or t.price <= 0:
            continue
        d = datetime.fromtimestamp(t.timestamp_ns / SECOND_NS, tz=IST).date()
        if d < today_ist:
            by_day.setdefault(d, []).append(t)

    if not by_day:
        return PreviousDayLevels(available=False)

    prev_day = max(by_day.keys())
    day_ticks = sorted(by_day[prev_day], key=lambda x: x.timestamp_ns)
    return PreviousDayLevels(
        available=True,
        prev_day_date=prev_day.isoformat(),
        pdh=round(max(t.price for t in day_ticks), 2),
        pdl=round(min(t.price for t in day_ticks), 2),
        pdc=round(day_ticks[-1].price, 2),
    )


def compute_options_intelligence(
    *,
    instrument: str,
    spot_price: float | None,
    option_ticks: Sequence[RecordedTick],
    future_ticks: Sequence[RecordedTick],
    now_ns: int,
) -> tuple[DerivativesMetrics, OptionsIntelligenceSummary]:
    """Compute ATM ±10 options, OI walls, honest PCR scopes, and futures basis."""
    expected_type = EXPECTED_EXPIRY_TYPE.get(instrument, "WEEKLY")
    step = STRIKE_STEP.get(instrument, 50.0)

    latest_fut = max(future_ticks, key=lambda t: t.timestamp_ns) if future_ticks else None
    fut_price = round(latest_fut.price, 2) if latest_fut else None
    fut_oi = latest_fut.oi if latest_fut else None
    basis = round(fut_price - spot_price, 2) if (fut_price is not None and spot_price) else None

    if not option_ticks:
        deriv = compute_derivatives_metrics([], futures_price=fut_price, futures_oi=fut_oi)
        summary = OptionsIntelligenceSummary(
            available=False,
            instrument=instrument,
            selected_expiry=None,
            expiry_status="UNAVAILABLE",
            expected_expiry_type=expected_type,
            atm_strike=round(spot_price / step) * step if spot_price else None,
            atm_window_strikes_expected=21,
            atm_window_strikes_paired=0,
            missing_strikes=(),
            atm_window_pcr=None,
            available_strikes_pcr=None,
            full_chain_pcr=None,
            pcr_scope="NONE",
            call_oi_wall=None,
            put_oi_wall=None,
            futures_price=fut_price,
            futures_oi=fut_oi,
            spot_futures_basis=basis,
            limitations=("No recorded options observations in snapshot; options intelligence unavailable.",),
        )
        return deriv, summary

    selected_expiry, expiry_status = select_authoritative_expiry(instrument, option_ticks, now_ns)
    filtered_opts = [
        t for t in option_ticks
        if (selected_expiry is None or not t.expiry or t.expiry.strip().upper() == selected_expiry)
        and t.strike is not None
        and t.option_type in ("CE", "PE")
    ]

    # Latest observation per (strike, option_type) + earliest observation for delta_oi
    latest_by_key: dict[tuple[float, str], RecordedTick] = {}
    earliest_oi_by_key: dict[tuple[float, str], int] = {}
    for t in sorted(filtered_opts, key=lambda x: x.timestamp_ns):
        assert t.strike is not None and t.option_type is not None
        key = (float(t.strike), t.option_type)
        if t.oi is not None and key not in earliest_oi_by_key:
            earliest_oi_by_key[key] = t.oi
        latest_by_key[key] = t

    observations: list[OptionStrikeObservation] = []
    for (strike, opt_type), t in latest_by_key.items():
        if t.oi is None:
            continue
        delta = (t.oi - earliest_oi_by_key[(strike, opt_type)]) if (strike, opt_type) in earliest_oi_by_key else None
        observations.append(
            OptionStrikeObservation(
                strike=strike,
                option_type=opt_type,
                oi=t.oi,
                delta_oi=delta,
                iv=t.iv,
            )
        )

    deriv = compute_derivatives_metrics(observations, futures_price=fut_price, futures_oi=fut_oi)

    atm_strike = round(spot_price / step) * step if spot_price else None
    limitations: list[str] = []
    missing_strikes: list[float] = []
    atm_paired = 0
    atm_window_pcr: float | None = None

    if atm_strike is not None:
        window_strikes = [atm_strike + offset * step for offset in range(-10, 11)]
        atm_ce_oi = 0
        atm_pe_oi = 0
        for s in window_strikes:
            has_ce = (s, "CE") in latest_by_key and latest_by_key[(s, "CE")].oi is not None
            has_pe = (s, "PE") in latest_by_key and latest_by_key[(s, "PE")].oi is not None
            if has_ce and has_pe:
                atm_paired += 1
            else:
                missing_strikes.append(s)
            if has_ce:
                atm_ce_oi += int(latest_by_key[(s, "CE")].oi or 0)
            if has_pe:
                atm_pe_oi += int(latest_by_key[(s, "PE")].oi or 0)
        if atm_ce_oi > 0:
            atm_window_pcr = round(atm_pe_oi / atm_ce_oi, 4)
        if missing_strikes:
            limitations.append(
                f"ATM±10 window incomplete ({atm_paired}/21 strikes paired; {len(missing_strikes)} missing)."
            )
    else:
        limitations.append("Spot price unavailable; cannot center ATM±10 strike window.")

    avail_pcr = deriv.local_pcr
    if atm_paired == 21 and avail_pcr is not None:
        pcr_scope = "FULL_CHAIN"
        full_chain_pcr = avail_pcr
    elif atm_window_pcr is not None:
        pcr_scope = "ATM_WINDOW_PARTIAL"
        full_chain_pcr = None
        limitations.append("Partial options coverage: full-chain PCR is not claimed.")
    elif avail_pcr is not None:
        pcr_scope = "AVAILABLE_STRIKES_ONLY"
        full_chain_pcr = None
        limitations.append("Only subset of strikes recorded; PCR reflects available strikes only.")
    else:
        pcr_scope = "NONE"
        full_chain_pcr = None

    call_wall = deriv.top_ce_strikes[0][0] if deriv.top_ce_strikes else None
    put_wall = deriv.top_pe_strikes[0][0] if deriv.top_pe_strikes else None

    return deriv, OptionsIntelligenceSummary(
        available=bool(observations),
        instrument=instrument,
        selected_expiry=selected_expiry,
        expiry_status=expiry_status,
        expected_expiry_type=expected_type,
        atm_strike=atm_strike,
        atm_window_strikes_expected=21,
        atm_window_strikes_paired=atm_paired,
        missing_strikes=tuple(missing_strikes),
        atm_window_pcr=atm_window_pcr,
        available_strikes_pcr=avail_pcr,
        full_chain_pcr=full_chain_pcr,
        pcr_scope=pcr_scope,
        call_oi_wall=call_wall,
        put_oi_wall=put_wall,
        futures_price=fut_price,
        futures_oi=fut_oi,
        spot_futures_basis=basis,
        limitations=tuple(limitations),
    )
