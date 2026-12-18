"""Compare lifecycle desired keys with observed quote identities without mutation."""
from __future__ import annotations

from collections.abc import Mapping, Iterable
from typing import Any


def _identity(row: Mapping[str, Any]) -> tuple[str, str, str]:
    return (
        str(row.get("exchange") or "").strip().upper(),
        str(row.get("segment") or "").strip().upper(),
        str(row.get("token") or "").strip(),
    )


def reconcile_observed_token_identities(
    lifecycle_snapshot: Mapping[str, Any],
    observed_records: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """Classify desired vs observed; never infer broker ACK or tick freshness.

    Venue-aware matching prevents a token reused across NSE and NFO from
    masquerading as an observed instrument. Legacy token-only test inputs
    remain comparable only when both sides omit venue metadata.
    """
    observed = {_identity(row) for row in observed_records if row.get("token") is not None}
    groups = {}
    for name, group in lifecycle_snapshot.get("groups", {}).items():
        desired = {_identity(row) for row in group.get("keys", ())}
        present = desired & observed
        missing = desired - observed
        groups[name] = {
            "active": bool(group.get("active")),
            "desired_count": len(desired),
            "observed_count": len(present),
            "not_observed_tokens": sorted(token for _, _, token in missing),
            "observed_tokens": sorted(token for _, _, token in present),
            "not_observed_keys": [
                {"exchange": exchange, "segment": segment, "token": token}
                for exchange, segment, token in sorted(missing)
            ],
            "status": "INACTIVE" if not group.get("active") else (
                "NO_DESIRED_TOKENS" if not desired else
                "OBSERVATIONS_INCOMPLETE" if missing else
                "ALL_DESIRED_TOKENS_OBSERVED"
            ),
        }
    return {
        "groups": groups,
        "broker_acknowledgement_verified": False,
        "semantics": "VENUE_AWARE_DESIRED_VS_OBSERVED_NO_BROKER_ACK_INFERENCE",
    }


def fence_token_coverage_snapshot(
    result: Mapping[str, Any], *,
    generation_unchanged: bool,
    initial_roster: Mapping[str, Any],
    current_roster: Mapping[str, Any],
) -> dict[str, Any]:
    """Suppress transition-period claims when the desired roster has rotated."""
    consistent = bool(generation_unchanged and initial_roster == current_roster)
    output = dict(result)
    output["snapshot_consistent"] = consistent
    output["status"] = "OBSERVED" if consistent else "RUNNER_TRANSITION"
    if not consistent:
        output["groups"] = {}
    return output
