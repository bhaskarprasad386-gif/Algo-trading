"""Fail-closed contract universe selection for the IV Skew / IV Flip scanner.

This module only resolves Angel One instrument-master rows. It does not subscribe,
open sockets, place orders, or alter any existing scanner universe.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from math import isfinite
from typing import Iterable, Mapping

from app.market_data.shared_index_expiry import locked_option_expiry_type_allowed


@dataclass(frozen=True)
class ResolvedOptionContract:
    symbol: str
    token: str
    exchange: str
    expiry: str
    strike: float
    option_type: str
    lot_size: int


@dataclass(frozen=True)
class ResolvedOptionUniverse:
    underlying: str
    expiry_type: str
    expiry: str
    spot_exchange: str
    option_exchange: str
    strike_step: float
    atm_strike: float
    strikes: tuple[float, ...]
    contracts: tuple[ResolvedOptionContract, ...]

    @property
    def tokens(self) -> tuple[str, ...]:
        return tuple(contract.token for contract in self.contracts)


def _parse_expiry(value: object) -> date | None:
    raw = str(value or "").strip()
    for fmt in ("%d%b%Y", "%d%b%y", "%Y-%m-%d", "%d-%b-%Y", "%d-%b-%y"):
        try:
            return datetime.strptime(raw.upper(), fmt).date()
        except ValueError:
            continue
    return None


def _positive_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        result = int(str(value).strip())
    except (TypeError, ValueError, OverflowError):
        return None
    return result if result > 0 else None


def resolve_option_universe(
    instruments: Iterable[Mapping[str, object]],
    *,
    underlying: str,
    expiry_type: str,
    spot: float,
    today: date,
    strike_count: int = 7,
) -> ResolvedOptionUniverse:
    """Resolve one exact expiry and a centered odd number of available strikes.

    WEEKLY excludes the final listed expiry in each calendar month (the
    monthly contract), then selects the nearest remaining expiry. MONTHLY
    selects the final listed expiry in the nearest month with future contracts.
    This prevents the same monthly contract from appearing in both streams.
    """
    symbol = str(underlying).strip().upper()
    kind = str(expiry_type).strip().upper()
    if symbol not in {"NIFTY", "BANKNIFTY"}:
        raise ValueError("only NIFTY and BANKNIFTY are configured for this scanner")
    allowed = {"NIFTY": {"WEEKLY", "MONTHLY"}, "BANKNIFTY": {"MONTHLY"}}[symbol]
    if kind not in allowed:
        expected = " or ".join(sorted(allowed))
        raise ValueError(f"{symbol} is configured for {expected} expiry only")
    if (
        isinstance(spot, bool)
        or not isinstance(spot, (int, float))
        or not isfinite(float(spot))
        or spot <= 0
    ):
        raise ValueError("a finite positive live spot price is required")
    if isinstance(strike_count, bool) or not isinstance(strike_count, int) or strike_count < 3 or strike_count % 2 != 1:
        raise ValueError("strike_count must be an odd integer of at least 3")

    option_exchange = "NFO"
    spot_exchange = "NSE"
    rows: list[tuple[date, str, float, str, int, str, str]] = []
    for item in instruments:
        if str(item.get("exch_seg", "")).strip().upper() != option_exchange:
            continue
        if str(item.get("instrumenttype", "")).strip().upper() != "OPTIDX":
            continue
        if str(item.get("name", "")).strip().upper() != symbol:
            continue
        expiry = _parse_expiry(item.get("expiry"))
        if expiry is None or expiry < today:
            continue
        option_symbol = str(item.get("symbol", "")).strip().upper()
        option_type = "CE" if option_symbol.endswith("CE") else "PE" if option_symbol.endswith("PE") else ""
        token = str(item.get("token", "")).strip()
        lot_size = _positive_int(item.get("lotsize"))
        raw_strike = item.get("strike")
        if isinstance(raw_strike, bool):
            continue
        try:
            strike = float(raw_strike) / 100.0
        except (TypeError, ValueError, OverflowError):
            continue
        if not option_type or not token or lot_size is None or not isfinite(strike) or strike <= 0:
            continue
        rows.append((expiry, str(item.get("expiry")).strip(), strike, option_type, lot_size, token, str(item.get("symbol", "")).strip()))

    if not rows:
        raise LookupError(f"no valid {symbol} option contracts found in instrument master")

    expiry_dates = sorted({row[0] for row in rows})
    # The instrument master is the source of truth for the actual expiry
    # calendar. For each month, its final listed expiry is the monthly
    # contract; weekly selection must never reuse that same date.
    monthly_expiries = {
        max(day for day in expiry_dates if (day.year, day.month) == (year, month))
        for year, month in {(day.year, day.month) for day in expiry_dates}
    }
    if kind == "WEEKLY":
        weekly_expiries = [day for day in expiry_dates if day not in monthly_expiries]
        if not weekly_expiries:
            raise LookupError(f"no distinct weekly {symbol} expiry found in instrument master")
        selected_date = weekly_expiries[0]
    else:
        nearest_month = (expiry_dates[0].year, expiry_dates[0].month)
        selected_date = max(
            day for day in expiry_dates
            if (day.year, day.month) == nearest_month
        )
    selected_rows = [row for row in rows if row[0] == selected_date]
    raw_expiries = {row[1] for row in selected_rows}
    if len(raw_expiries) != 1:
        raise LookupError("instrument master has conflicting expiry representations for selected contracts")
    strikes = sorted({row[2] for row in selected_rows})
    if len(strikes) < strike_count:
        raise LookupError(f"only {len(strikes)} strikes available for {symbol}; {strike_count} required")

    # Anchor the exact selected window to the spot. Mixed strike intervals
    # outside that window (e.g. deep OTM monthly contracts) do not affect IV
    # skew pairs. On midpoint ties choose the upper strike consistently.
    # Never slide the window at the edge.
    atm_index = min(
        range(len(strikes)),
        key=lambda idx: (abs(strikes[idx] - float(spot)), -strikes[idx]),
    )
    atm_strike = strikes[atm_index]
    half = strike_count // 2
    start = atm_index - half
    end = atm_index + half + 1
    if start < 0 or end > len(strikes):
        raise LookupError(
            f"live-spot ATM {atm_strike} cannot form ATM +/- {half} strikes from available ladder"
        )
    selected_strikes = tuple(strikes[start:end])
    if selected_strikes[half] != atm_strike:
        raise LookupError("selected strike window is not centered on the live-spot ATM")
    ladder_steps = [b - a for a, b in zip(selected_strikes, selected_strikes[1:])]
    strike_step = ladder_steps[0] if ladder_steps else 0.0
    if strike_step <= 0 or any(abs(step - strike_step) > 1e-8 for step in ladder_steps):
        raise LookupError("selected option strike ladder is not uniformly spaced; refusing non-equidistant IV skew pairs")

    contracts = []
    seen: set[tuple[float, str]] = set()
    seen_tokens: set[str] = set()
    for row_expiry, _, strike, option_type, lot_size, token, trading_symbol in selected_rows:
        if strike not in selected_strikes:
            continue
        key = (strike, option_type)
        if token in seen_tokens:
            raise LookupError(f"duplicate instrument token in {symbol} option universe: {token}")
        seen_tokens.add(token)
        if key in seen:
            raise LookupError(f"duplicate {symbol} contract for strike={strike} type={option_type}")
        seen.add(key)
        contracts.append(ResolvedOptionContract(
            symbol=trading_symbol,
            token=token, exchange=option_exchange,
            expiry=row_expiry.isoformat(), strike=strike,
            option_type=option_type, lot_size=lot_size,
        ))
    expected_pairs = {(strike, side) for strike in selected_strikes for side in ("CE", "PE")}
    if seen != expected_pairs:
        missing = sorted(expected_pairs - seen)
        raise LookupError(f"incomplete CE/PE strike window; missing={missing}")
    contracts.sort(key=lambda item: (item.strike, item.option_type))
    return ResolvedOptionUniverse(
        underlying=symbol, expiry_type=kind, expiry=selected_date.isoformat(),
        spot_exchange=spot_exchange, option_exchange=option_exchange,
        strike_step=strike_step, atm_strike=atm_strike, strikes=selected_strikes,
        contracts=tuple(contracts),
    )


def resolve_shared_option_universe(
    descriptors: Iterable[object], *, underlying: str, expiry_type: str,
    strike_count: int,
) -> ResolvedOptionUniverse:
    """Project the confirmed Shared Runner roster without a second subscription selector."""
    symbol = str(underlying).strip().upper()
    kind = str(expiry_type).strip().upper()
    if (symbol, kind, strike_count) not in {("NIFTY", "WEEKLY", 13), ("BANKNIFTY", "MONTHLY", 11)}:
        raise ValueError("unsupported shared option roster scope")
    contracts: list[ResolvedOptionContract] = []
    expiries: set[str] = set()
    families: set[str] = set()
    for descriptor in descriptors:
        if str(getattr(descriptor, "underlying", "")).upper() != symbol:
            continue
        key = descriptor.key
        expiry = str(descriptor.expiry or "")[:10]
        strike = descriptor.strike
        side = str(descriptor.option_type or "").upper()
        lot = descriptor.lot_size
        token = str(key.token).strip()
        if (
            str(descriptor.instrument_type).lower() != "option"
            or not locked_option_expiry_type_allowed(symbol, str(descriptor.expiry_type).upper())
            or str(key.exchange).upper() != "NFO" or str(key.segment).upper() != "NFO"
            or str(descriptor.exchange).upper() != "NFO" or str(descriptor.segment).upper() != "NFO"
            or _parse_expiry(expiry) is None
            or isinstance(strike, bool) or not isinstance(strike, (int, float))
            or not isfinite(float(strike)) or strike <= 0
            or side not in {"CE", "PE"} or not token
            or isinstance(lot, bool) or not isinstance(lot, int) or lot <= 0
        ):
            raise LookupError("invalid shared option descriptor")
        expiries.add(expiry)
        families.add(str(descriptor.expiry_type).upper())
        contracts.append(ResolvedOptionContract(
            symbol=str(descriptor.symbol), token=token, exchange="NFO", expiry=expiry,
            strike=float(strike), option_type=side, lot_size=lot,
        ))
    strikes = tuple(sorted({contract.strike for contract in contracts}))
    pairs = {(contract.strike, contract.option_type) for contract in contracts}
    if (
        len(expiries) != 1 or len(families) != 1 or len(strikes) != strike_count
        or len(contracts) != strike_count * 2
        or len({contract.token for contract in contracts}) != len(contracts)
        or pairs != {(strike, side) for strike in strikes for side in ("CE", "PE")}
    ):
        raise LookupError("incomplete or inconsistent shared option roster")
    steps = [b - a for a, b in zip(strikes, strikes[1:])]
    if not steps or steps[0] <= 0 or any(abs(step - steps[0]) > 1e-8 for step in steps):
        raise LookupError("non-uniform shared option strike ladder")
    return ResolvedOptionUniverse(
        underlying=symbol, expiry_type=next(iter(families)), expiry=next(iter(expiries)),
        spot_exchange="NSE", option_exchange="NFO", strike_step=steps[0],
        atm_strike=strikes[len(strikes) // 2], strikes=strikes,
        contracts=tuple(sorted(contracts, key=lambda item: (item.strike, item.option_type))),
    )

