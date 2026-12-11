"""Validate IV provenance without imposing a quote or Greek age cutoff."""
from __future__ import annotations

from math import isfinite


def valid_native_iv(value, source, captured_at_ns, observed_at_ns, *, maximum=500.0) -> bool:
    """Validate broker-native IV, including its independent response clock.

    The persisted/UI unit is percentage points; the live quote adapter uses a
    decimal and passes maximum=5.0. Age is deliberately not an eligibility gate.
    """
    return (
        source == "ANGEL_ONE"
        and isinstance(value, (int, float)) and not isinstance(value, bool)
        and isfinite(value) and 0 < value <= maximum
        and isinstance(captured_at_ns, int) and not isinstance(captured_at_ns, bool)
        and 0 < captured_at_ns <= observed_at_ns
    )


def valid_persisted_native_iv(row, now_ns: int) -> bool:
    return valid_native_iv(
        row.iv, row.iv_source, row.iv_timestamp_ns,
        min(row.sampled_at_ns, now_ns),
    )


def live_iv_source_policy(*, model_iv_requested=False, model_iv_configured=False) -> dict:
    """Static capability contract, not a claim of live broker availability."""
    return {
        "signal_source": "ANGEL_ONE_OPTION_GREEKS",
        "model_iv_in_live_signals": bool(model_iv_configured),
        "model_iv_in_primary_signals": False,
        "model_iv_requested": bool(model_iv_requested),
        "local_iv_fallback_enabled": False,
        "model_iv_role": "SEPARATE_LIVE_SIGNAL_LANE" if model_iv_requested else "DISABLED",
        "model_iv_authorizes_alerts": False,
        "capture_age_is_diagnostic": True,
    }


def valid_alert_iv_input(iv_input, iv_source, captured_at_ns, now_ns=None) -> bool:
    # Legacy explicit midpoint observations remain supported for isolated replay
    # fixtures. Production sampler produces only verified Angel One native IV.
    if iv_input == "BID_ASK_MIDPOINT":
        return iv_source is None
    return (
        iv_input == "BROKER_NATIVE" and iv_source == "ANGEL_ONE"
        and isinstance(captured_at_ns, int) and not isinstance(captured_at_ns, bool)
        and captured_at_ns > 0 and (now_ns is None or captured_at_ns <= now_ns)
    )
