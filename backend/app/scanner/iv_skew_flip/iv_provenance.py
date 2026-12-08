"""Validate IV provenance without imposing a quote or Greek age cutoff."""
from __future__ import annotations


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
