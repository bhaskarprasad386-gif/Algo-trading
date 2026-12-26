"""Read-only historical native IV qualification layer.

Never modifies, rewrites, or deletes original capture JSON files.
Separates raw capture evidence from signal-qualified observations.
"""
from __future__ import annotations

from typing import Any

from .iv_provenance import valid_native_iv
from .nse_fno_session import NSEFnoSessionPolicy, same_ist_session


def qualify_native_capture(
    capture: dict[str, Any],
    *,
    session_policy: NSEFnoSessionPolicy | None = None,
    prior_capture: dict[str, Any] | None = None,
    max_interval_seconds: float = 120.0,
) -> dict[str, Any]:
    """Classify a native IV capture record without mutating it."""
    policy = session_policy or NSEFnoSessionPolicy()
    flags: list[str] = []

    captured_at_ns = capture.get("captured_at_ns") if isinstance(capture, dict) else None
    expected_contracts = capture.get("expected_contracts") if isinstance(capture, dict) else None
    values = capture.get("values") if isinstance(capture, dict) else None

    if (type(captured_at_ns) is not int or not 0 < captured_at_ns < 2**63
            or not isinstance(values, list)):
        return {
            "raw_evidence_valid": False,
            "signal_qualified": False,
            "flags": ("INVALID_OR_MISSING_IV",),
            "broker_source_time_verified": False,
        }

    # Angel One option_greeks() supplies no exchange calculation timestamp.
    flags.append("BROKER_SOURCE_TIME_UNVERIFIED")

    session = policy.evaluate(captured_at_ns)
    if session.is_open:
        flags.append("IN_SESSION")
    else:
        flags.append("OUTSIDE_MARKET_SESSION")

    if type(expected_contracts) is not int or expected_contracts <= 0 or len(values) != expected_contracts:
        flags.append("PARTIAL_CHAIN")

    valid_rows = 0
    strikes: dict[tuple[str, str, float], set[str]] = {}
    seen_tokens: set[str] = set()
    invalid_identity = False
    for row in values:
        if not isinstance(row, dict):
            continue
        ok = valid_native_iv(
            row.get("value"), row.get("source"), row.get("captured_at_ns"),
            captured_at_ns, maximum=5.0,
        )
        if ok:
            valid_rows += 1
            strike = row.get("strike")
            opt_type = str(row.get("option_type") or "").upper()
            underlying = row.get("underlying")
            expiry = row.get("expiry")
            token = row.get("token")
            if (type(strike) not in (int, float) or not 0 < strike < float("inf")
                    or opt_type not in {"CE", "PE"}
                    or not isinstance(underlying, str) or not underlying
                    or not isinstance(expiry, str) or not expiry
                    or not isinstance(token, str) or not token or token in seen_tokens):
                invalid_identity = True
                continue
            seen_tokens.add(token)
            sides = strikes.setdefault((underlying, expiry, float(strike)), set())
            if opt_type in sides:
                invalid_identity = True
            sides.add(opt_type)

    if valid_rows == 0 or valid_rows < len(values):
        flags.append("INVALID_OR_MISSING_IV")

    if invalid_identity or not strikes or any(sides != {"CE", "PE"} for sides in strikes.values()):
        flags.append("CE_PE_PAIR_INCOMPLETE")

    if prior_capture is not None:
        prior_ns = prior_capture.get("captured_at_ns") if isinstance(prior_capture, dict) else None
        if type(prior_ns) is not int or not 0 < prior_ns < captured_at_ns:
            flags.append("INVALID_OR_MISSING_IV")
        else:
            if not same_ist_session(prior_ns, captured_at_ns) or not policy.evaluate(prior_ns).is_open:
                flags.append("CROSS_SESSION_GAP")
            interval_s = (captured_at_ns - prior_ns) / 1_000_000_000
            if interval_s > max_interval_seconds:
                flags.append("LONG_IV_INTERVAL")

    disqualifiers = {
        "OUTSIDE_MARKET_SESSION",
        "CROSS_SESSION_GAP",
        "LONG_IV_INTERVAL",
        "PARTIAL_CHAIN",
        "CE_PE_PAIR_INCOMPLETE",
        "INVALID_OR_MISSING_IV",
    }
    signal_qualified = (
        session.is_open
        and valid_rows > 0
        and not any(f in disqualifiers for f in flags)
    )
    return {
        "raw_evidence_valid": valid_rows > 0,
        "signal_qualified": signal_qualified,
        "flags": tuple(flags),
        "session_reason": session.reason,
        "calendar_verified": session.calendar_verified,
        "broker_source_time_verified": False,
        "valid_contracts": valid_rows,
    }


def qualify_observation_pair(
    prior_iv: float | None,
    prior_ts_ns: int | None,
    current_iv: float | None,
    current_ts_ns: int | None,
    *,
    session_policy: NSEFnoSessionPolicy | None = None,
    max_interval_seconds: float = 120.0,
) -> dict[str, Any]:
    """Qualify a historical IV comparison pair for research vs momentum."""
    policy = session_policy or NSEFnoSessionPolicy()
    flags: list[str] = ["BROKER_SOURCE_TIME_UNVERIFIED"]

    if (any(type(iv) not in (int, float) or not 0 < iv <= 500.0
            for iv in (prior_iv, current_iv))
            or type(prior_ts_ns) is not int or type(current_ts_ns) is not int
            or not 0 < prior_ts_ns < 2**63 or not 0 < current_ts_ns < 2**63):
        flags.append("INVALID_OR_MISSING_IV")
        return {
            "raw_diff": None,
            "interval_seconds": None,
            "momentum_qualified": False,
            "flags": tuple(flags),
        }

    raw_diff = round(float(current_iv) - float(prior_iv), 6)
    interval_seconds = round((current_ts_ns - prior_ts_ns) / 1_000_000_000, 3)

    if current_ts_ns <= prior_ts_ns:
        flags.append("INVALID_OR_MISSING_IV")
        return {
            "raw_diff": raw_diff,
            "interval_seconds": interval_seconds,
            "momentum_qualified": False,
            "flags": tuple(flags),
        }

    cur_session = policy.evaluate(current_ts_ns)
    flags.append("IN_SESSION" if cur_session.is_open else "OUTSIDE_MARKET_SESSION")
    if not same_ist_session(prior_ts_ns, current_ts_ns) or not policy.evaluate(prior_ts_ns).is_open:
        flags.append("CROSS_SESSION_GAP")
    if (current_ts_ns - prior_ts_ns) / 1_000_000_000 > max_interval_seconds:
        flags.append("LONG_IV_INTERVAL")

    momentum_qualified = (
        cur_session.is_open
        and "CROSS_SESSION_GAP" not in flags
        and "LONG_IV_INTERVAL" not in flags
    )
    return {
        "raw_diff": raw_diff,
        "interval_seconds": interval_seconds,
        "momentum_qualified": momentum_qualified,
        "flags": tuple(flags),
    }
