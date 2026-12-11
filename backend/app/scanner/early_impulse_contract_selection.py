"""Pure canonical instrument/ATM selection shared by Early Impulse adapters."""
from __future__ import annotations
from datetime import date, datetime
from math import isfinite
from typing import Any
from app.market_data.contracts import InstrumentKey

def _parse_option_expiry(value: str) -> date | None:
    text = str(value or "").strip().upper()
    for fmt in ("%Y-%m-%d", "%d%b%Y", "%d-%b-%Y", "%d%b%y", "%d-%b-%y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _has_canonical_role_identity(descriptor: Any) -> bool:
    """Validate role metadata against the locked NSE/NFO canonical identity."""
    kind = str(getattr(descriptor, "instrument_type", "") or "").strip().lower()
    expected_exchange = "NSE" if kind == "index" else "NFO" if kind == "future" else None
    key = getattr(descriptor, "key", None)
    if expected_exchange is None or not isinstance(key, InstrumentKey):
        return False
    return all(
        str(value or "").strip().upper() == expected_exchange
        for value in (
            getattr(descriptor, "exchange", None),
            getattr(descriptor, "segment", None),
            getattr(key, "exchange", None),
            getattr(key, "segment", None),
        )
    )


def select_nearest_atm_pair(descriptors: tuple[Any, ...], underlying: str, spot: float) -> tuple[Any, Any] | None:
    """Return one unambiguous, valid ATM CE/PE pair from active descriptors."""
    normalized_underlying = str(underlying or "").strip().upper()
    if (
        normalized_underlying not in {"NIFTY", "BANKNIFTY"}
        or isinstance(spot, bool) or not isinstance(spot, (int, float))
        or not isfinite(spot) or spot <= 0
    ):
        return None

    # Keep the scanner's option context on the same canonical expiry family
    # as the live IV universe: NIFTY weekly, BANKNIFTY monthly. Shared Runner
    # may own both families simultaneously; choosing the globally nearest
    # expiry can silently attach the wrong BANKNIFTY weekly chain.
    required_expiry_type = "WEEKLY" if normalized_underlying == "NIFTY" else "MONTHLY"
    candidates = []
    for item in descriptors or ():
        if (
            str(getattr(item, "underlying", "") or "").strip().upper() != normalized_underlying
            or str(getattr(item, "instrument_type", "") or "").strip().lower() != "option"
            or str(getattr(item, "expiry_type", "") or "").strip().upper() != required_expiry_type
        ):
            continue
        key = getattr(item, "key", None)
        strike = getattr(item, "strike", None)
        side = str(getattr(item, "option_type", "") or "").strip().upper()
        expiry = str(getattr(item, "expiry", "") or "").strip()
        expiry_type = str(getattr(item, "expiry_type", "") or "").strip().upper()
        expiry_date = _parse_option_expiry(expiry)
        if (
            not isinstance(key, InstrumentKey)
            or isinstance(strike, bool) or not isinstance(strike, (int, float))
            or not isfinite(strike) or strike <= 0
            or side not in {"CE", "PE"}
            or expiry_date is None or not expiry_type
        ):
            continue
        # Descriptor identity must agree with the canonical key; never pair
        # metadata that points at a different exchange/segment.
        descriptor_exchange = str(getattr(item, "exchange", "") or "").strip().upper()
        descriptor_segment = str(getattr(item, "segment", "") or "").strip().upper()
        key_exchange = str(key.exchange or "").strip().upper()
        key_segment = str(key.segment or "").strip().upper()
        if (
            descriptor_exchange != "NFO" or descriptor_segment != "NFO"
            or key_exchange != "NFO" or key_segment != "NFO"
            or descriptor_exchange != key_exchange
            or descriptor_segment != key_segment
        ):
            continue
        candidates.append((item, float(strike), side, expiry, expiry_type, expiry_date))

    if not candidates:
        return None

    # Shared Runner may legitimately own weekly and monthly chains together.
    # Normalize supported broker expiry formats before ordering: raw strings
    # such as 27NOV2026 and 03DEC2026 do not sort chronologically.
    # Keep original expiry text in selected descriptor metadata.
    expiry_families = sorted({
        (expiry_date, expiry, expiry_type)
        for _, _, _, expiry, expiry_type, expiry_date in candidates
    })
    for expiry_date, expiry, expiry_type in expiry_families:
        family = [
            row for row in candidates
            if row[3] == expiry and row[4] == expiry_type and row[5] == expiry_date
        ]
        strike_distances = {
            strike: abs(strike - float(spot))
            for strike in {row[1] for row in family}
        }
        nearest_distance = min(strike_distances.values())
        nearest_strikes = [
            strike for strike, distance in strike_distances.items()
            if distance == nearest_distance
        ]
        # If spot is exactly between two strikes, registry ordering must not
        # decide which option pair supplies confirmation. Treat this expiry as
        # ambiguous and try the next expiry family, if one exists.
        if len(nearest_strikes) != 1:
            continue
        nearest_strike = nearest_strikes[0]
        at_strike = [row for row in family if row[1] == nearest_strike]
        by_side: dict[str, list[Any]] = {"CE": [], "PE": []}
        for item, _, side, _, _, _ in at_strike:
            by_side[side].append(item)
        # An ambiguous family is not resolved by registry order. Continue to
        # the next expiry only when this family lacks an unambiguous pair.
        if len(by_side["CE"]) != 1 or len(by_side["PE"]) != 1:
            continue
        ce, pe = by_side["CE"][0], by_side["PE"][0]
        if ce.key != pe.key:
            return ce, pe
    return None

