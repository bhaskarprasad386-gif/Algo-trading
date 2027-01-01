"""Causal paired-IV observation. Never authorizes trading alerts.

A valid pair requires independently observed CE and PE native-IV histories,
same expiry/session, and bounded end-capture skew. It does not infer buying.
"""
from __future__ import annotations

from .gradual_iv import observe_gradual_iv

def observe_paired_iv(ce_points, pe_points, *, now_ns, max_pair_skew_seconds=60,
                      max_last_capture_age_seconds=90, window_seconds=300):
    base = {"authorization": "OBSERVATION_ONLY", "status": "WARMING",
            "directional_divergence_pp": None, "ce": None, "pe": None}
    if (type(now_ns) is not int or now_ns <= 0
            or type(max_pair_skew_seconds) is not int or max_pair_skew_seconds < 0
            or type(max_last_capture_age_seconds) is not int or max_last_capture_age_seconds < 0):
        return {**base, "status": "INVALID_ARGUMENTS"}
    ce = observe_gradual_iv(ce_points, now_ns=now_ns, window_seconds=window_seconds)
    pe = observe_gradual_iv(pe_points, now_ns=now_ns, window_seconds=window_seconds)
    result = {**base, "ce": ce, "pe": pe}
    if ce["status"] != "OBSERVED" or pe["status"] != "OBSERVED":
        return {**result, "status": "INCOMPLETE_PAIRED_HISTORY"}
    if (ce_points[-1].expiry != pe_points[-1].expiry
            or ce_points[-1].session != pe_points[-1].session):
        return {**result, "status": "PAIR_EXPIRY_OR_SESSION_MISMATCH"}
    # Preserve end-capture rejection precedence for existing diagnostics.
    skew = abs(ce["last_capture_ns"] - pe["last_capture_ns"])
    if skew > max_pair_skew_seconds * 1_000_000_000:
        return {**result, "status": "PAIR_CAPTURE_SKEW"}
    # Both observation periods must start comparably, not just finish together.
    start_skew = abs(ce["first_capture_ns"] - pe["first_capture_ns"])
    if start_skew > max_pair_skew_seconds * 1_000_000_000:
        return {**result, "status": "PAIR_START_CAPTURE_SKEW",
                "pair_start_capture_skew_ns": start_skew}
    if now_ns - min(ce["last_capture_ns"], pe["last_capture_ns"]) > max_last_capture_age_seconds * 1_000_000_000:
        return {**result, "status": "STALE_PAIRED_IV"}
    divergence = ce["net_change_pp"] - pe["net_change_pp"]
    return {**result, "status": "OBSERVED",
            "directional_divergence_pp": divergence,
            "bullish_relative_iv": divergence > 0,
            "bearish_relative_iv": divergence < 0,
            "pair_capture_skew_ns": skew,
            "pair_start_capture_skew_ns": start_skew,
            "evidence": "RELATIVE_IV_CHANGE_NOT_DIRECTIONAL_TRADE_PROOF"}
