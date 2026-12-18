"""Read-only aggregate coverage assessment for Shared Runner health snapshots.

This uses the existing lifecycle and tick-driven group summaries. It does not
claim that lifecycle aggregate counts prove individual broker token ownership.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

EXPECTED = {"NIFTY": {"option": 26, "index": 1, "future": 1},
            "BANKNIFTY": {"option": 22, "index": 1, "future": 1}}


def assess_feed_coverage(
    lifecycle: Mapping[str, Any],
    feed_groups: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """Describe coverage without changing signal gates or subscribing anything."""
    rows: dict[str, dict[str, Any]] = {}
    for underlying, expected in EXPECTED.items():
        for kind, count in expected.items():
            group = feed_groups.get(f"{underlying}:{kind}", {})
            observed = max(0, int(group.get("count", 0) or 0))
            fresh = max(0, int(group.get("fresh_count", 0) or 0))
            fresh = min(fresh, observed)
            if kind == "option":
                active = lifecycle.get("options_active")
            elif kind == "future":
                active = lifecycle.get("futures_active")
            else:
                active = lifecycle.get("spot_active")
            if active is False:
                status = "LIFECYCLE_INACTIVE"
            elif observed == 0:
                status = "NO_OBSERVED_QUOTE"
            elif observed < count:
                status = "OBSERVATION_INCOMPLETE"
            elif fresh < count:
                status = "QUOTE_AGE_PARTIAL"
            else:
                status = "FRESH_AT_SAMPLE"
            rows[f"{underlying}:{kind}"] = {
                "expected": count, "observed": observed, "fresh_at_sample": fresh,
                "lifecycle_active": active, "status": status,
            }
    return {
        "groups": rows,
        "lifecycle_subscription_counts": {
            "spot": lifecycle.get("spot_instruments"),
            "futures": lifecycle.get("futures_instruments"),
            "options": lifecycle.get("options_instruments"),
        },
        "subscription_identity_verified": False,
        "reason": "AGGREGATE_ONLY_PER_TOKEN_ROSTER_REQUIRED",
        "policy": "READ_ONLY_DIAGNOSTIC_NOT_SCANNER_ELIGIBILITY",
    }
