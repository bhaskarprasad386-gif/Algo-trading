"""Roster V2 read-only migration snapshot.

Produces deterministic migration evidence without rewriting the legacy ledger.
No archive deletion, roster mutation or cloud write is authorized here.
"""
import hashlib
import json
from .drive_archive_retirement_plan import plan
from .drive_archive_evidence_v2 import canonical_evidence


def build_roster_v2_snapshot(ledger, catalog, stream):
    legacy = plan(ledger, catalog, stream)
    if legacy.get("deletion_allowed") is not False:
        raise ValueError("legacy plan must deny deletion")
    entries = []
    names = set()
    for row in sorted(legacy["shards"], key=lambda item: item["shard"]):
        shard = row["shard"]
        if not isinstance(shard, str) or not shard or shard in names:
            raise ValueError("invalid or duplicate shard")
        names.add(shard)
        identity = row["identity"]
        if not isinstance(identity, (tuple, list)) or len(identity) != 3:
            raise ValueError("invalid roster identity")
        if any(type(x) is not int or x < 0 for x in identity):
            raise ValueError("invalid roster identity components")
        # Missing or ambiguous archive evidence is a hard migration stop.
        evidence = canonical_evidence(row)
        entries.append({
            "shard": shard,
            "identity": list(identity),
            "evidence_sha256": hashlib.sha256(evidence.encode("utf-8")).hexdigest(),
        })
    if len(entries) != legacy["roster_count"]:
        raise ValueError("roster count changed")
    if len(entries) > legacy["roster_capacity"]:
        raise ValueError("roster capacity exceeded")
    payload = {"schema_version": 2, "stream": stream, "entries": entries}
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    return {"state": "ROSTER_V2_SNAPSHOT_READY", "snapshot": payload,
            "snapshot_sha256": digest, "deletion_allowed": False}


def verify_roster_v2_snapshot(ledger, catalog, stream, snapshot):
    """Re-read the legacy roster to reject stale migration snapshots."""
    current = build_roster_v2_snapshot(ledger, catalog, stream)
    if snapshot != current["snapshot"]:
        raise ValueError("roster changed since snapshot")
    return {"state": "ROSTER_V2_REVALIDATED", "snapshot_sha256": current["snapshot_sha256"],
            "deletion_allowed": False}
