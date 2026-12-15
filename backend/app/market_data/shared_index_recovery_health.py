"""Pure health classification for the Shared Index event-transport supervisor.

This module deliberately does not restart runners or touch broker subscriptions.
The lifecycle owner in app.main remains the only recovery authority.
"""
from __future__ import annotations

EXPECTED_EVENT_LANES = ("spot", "options", "futures")


def degraded_event_transport_lanes(transport: object) -> dict[str, str]:
    """Return every lane that cannot be proven healthy from one snapshot.

    Missing/malformed transport state is degraded, never interpreted as healthy.
    A lane is healthy only when its explicit status is RUNNING.
    """
    if not isinstance(transport, dict):
        return {"transport": "INVALID_SNAPSHOT"}
    if transport.get("enabled") is not True:
        return {"transport": "STOPPED_OR_DISABLED"}
    lanes = transport.get("lanes")
    if not isinstance(lanes, dict):
        return {"transport": "LANES_UNAVAILABLE"}
    degraded: dict[str, str] = {}
    for lane in EXPECTED_EVENT_LANES:
        details = lanes.get(lane)
        if not isinstance(details, dict):
            degraded[lane] = "MISSING_OR_INVALID"
            continue
        status = details.get("status")
        if status != "RUNNING":
            degraded[lane] = str(status or "UNKNOWN")
    unexpected = sorted(set(lanes) - set(EXPECTED_EVENT_LANES))
    for lane in unexpected:
        degraded[f"unexpected:{lane}"] = "UNEXPECTED_LANE"
    return degraded


def lane_local_recovery_eligible(degraded: dict[str, str]) -> bool:
    """Only known worker/lane faults are eligible for in-place retirement.

    Missing ownership, malformed snapshots or shared storage faults still
    require the existing serialized global lifecycle recovery.
    """
    from .shared_index_event_transport import LANE_RECOVERY_STATUSES
    return bool(degraded) and all(
        lane in EXPECTED_EVENT_LANES and status in LANE_RECOVERY_STATUSES
        for lane, status in degraded.items()
    )
