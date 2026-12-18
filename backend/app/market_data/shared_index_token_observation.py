"""Compare lifecycle desired tokens with observed quote tokens without mutation."""
from __future__ import annotations

from collections.abc import Mapping, Iterable
from typing import Any


def reconcile_observed_token_identities(
    lifecycle_snapshot: Mapping[str, Any],
    observed_records: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """Classify token presence only; neither broker ACK nor freshness is inferred."""
    observed = {str(r.get("token")) for r in observed_records if r.get("token") is not None}
    groups = {}
    for name, group in lifecycle_snapshot.get("groups", {}).items():
        desired = {str(r["token"]) for r in group.get("keys", ())}
        groups[name] = {
            "active": bool(group.get("active")),
            "desired_count": len(desired),
            "observed_count": len(desired & observed),
            "not_observed_tokens": sorted(desired - observed),
            "observed_tokens": sorted(desired & observed),
            "status": "INACTIVE" if not group.get("active") else (
                "NO_DESIRED_TOKENS" if not desired else
                "OBSERVATIONS_INCOMPLETE" if desired - observed else
                "ALL_DESIRED_TOKENS_OBSERVED"
            ),
        }
    return {
        "groups": groups,
        "broker_acknowledgement_verified": False,
        "semantics": "DESIRED_VS_OBSERVED_ONLY_NO_BROKER_ACK_INFERENCE",
    }
