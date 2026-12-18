"""Pure, read-only contract coverage diagnostics; never initiates subscriptions.

Coverage and quote age are independent. An aged quote is NOT an absent
subscription and this module must not gate scanner signal eligibility.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any


def diagnose_contract_coverage(
    expected: Iterable[Mapping[str, Any]],
    subscribed_tokens: Iterable[str],
    observed: Iterable[Mapping[str, Any]],
    *,
    fresh_threshold_seconds: float = 5.0,
) -> dict[str, Any]:
    """Compare expected roster, subscriptions and received quotes by exact token.

    Inputs are copies of existing read-only snapshots. An absent observation
    means no tick is represented in this snapshot, not proof the broker never
    delivered one. Caller must supply source age, not persisted-data age.
    """
    if fresh_threshold_seconds < 0:
        raise ValueError("fresh_threshold_seconds must be nonnegative")
    expected_rows = [dict(row) for row in expected]
    subscribed = {str(token) for token in subscribed_tokens}
    by_token = {str(row.get("token")): dict(row) for row in observed if row.get("token") is not None}
    seen: set[str] = set()
    results = []
    counts: Counter[str] = Counter()
    for row in expected_rows:
        token = str(row.get("token") or "")
        if not token or token in seen:
            raise ValueError("expected roster requires unique nonempty tokens")
        seen.add(token)
        quote = by_token.get(token)
        reason = "OK"
        if token not in subscribed:
            reason = "NOT_SUBSCRIBED"
        elif quote is None:
            reason = "SUBSCRIBED_NO_TICK"
        elif (row.get("expiry") is not None and quote.get("expiry") is not None
              and str(row["expiry"]) != str(quote["expiry"])):
            reason = "WRONG_EXPIRY"
        elif (row.get("option_type") is not None and quote.get("option_type") is not None
              and str(row["option_type"]).upper() != str(quote["option_type"]).upper()):
            reason = "TOKEN_MISMATCH"
        else:
            age = quote.get("age_seconds")
            if age is None:
                reason = "UNKNOWN_AGE"
            else:
                try:
                    value = float(age)
                    if value < 0 or value != value:
                        reason = "UNKNOWN_AGE"
                    elif value > fresh_threshold_seconds:
                        reason = "QUOTE_AGED"
                except (ValueError, TypeError, OverflowError):
                    reason = "UNKNOWN_AGE"
        counts[reason] += 1
        results.append({
            "token": token,
            "underlying": row.get("underlying"),
            "instrument_type": row.get("instrument_type"),
            "option_type": row.get("option_type"),
            "strike": row.get("strike"),
            "expiry": row.get("expiry"),
            "reason": reason,
            "subscribed": token in subscribed,
            "observed": quote is not None,
            "age_seconds": quote.get("age_seconds") if quote else None,
        })
    return {
        "expected": len(results),
        "subscribed": sum(item["subscribed"] for item in results),
        "observed": sum(item["observed"] for item in results),
        "fresh": counts["OK"],
        "aged": counts["QUOTE_AGED"],
        "reason_counts": dict(counts),
        "contracts": results,
        "policy": "DIAGNOSTIC_ONLY_NO_SIGNAL_AGE_GATE",
    }
