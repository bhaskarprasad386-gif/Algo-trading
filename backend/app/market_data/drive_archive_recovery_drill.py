"""Isolated cloud recovery drill; no live restore and no deletion.

A drill downloads an archived candidate into a temporary directory, checks its
seal and logical archive integrity, and revalidates the source roster afterwards.
"""
from pathlib import Path

from .drive_archive_retirement_plan import plan
from .drive_archive_qualification import qualify


def _candidate(ledger, catalog, stream, shard):
    rows = [row for row in plan(ledger, catalog, stream)["shards"]
            if row["shard"] == shard]
    if len(rows) != 1 or len(rows[0]["candidates"]) != 1:
        raise ValueError("missing or ambiguous archive candidate")
    row = rows[0]
    return row["identity"], row["candidates"][0]


def drill_cloud_recovery(*, ledger, catalog, remote, stream, shard, scratch,
                         max_bytes):
    """Verify real cloud readback, then reject roster changes during download."""
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("invalid recovery budget")
    root = Path(scratch)
    if not root.is_dir() or root.is_symlink():
        raise ValueError("invalid recovery scratch directory")
    identity, candidate = _candidate(ledger, catalog, stream, shard)
    result = qualify(catalog, remote, stream, shard, identity, candidate,
                     root, max_bytes=max_bytes)
    if result.get("state") != "CLOUD_READBACK_QUALIFIED":
        raise ValueError("cloud readback did not qualify")
    identity_after, candidate_after = _candidate(ledger, catalog, stream, shard)
    if identity_after != identity or candidate_after != candidate:
        raise ValueError("roster changed during cloud recovery drill")
    return {
        "state": "ISOLATED_CLOUD_RECOVERY_VERIFIED",
        "stream": stream,
        "shard": shard,
        "archive_sha256": candidate["sha256"],
        "logical_sha256": candidate["logical_sha256"],
        "records": candidate["records"],
        "max_sequence": candidate["max_sequence"],
        "restored_to_live": False,
        "deletion_allowed": False,
    }
