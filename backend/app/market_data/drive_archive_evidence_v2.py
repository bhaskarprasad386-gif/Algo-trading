"""Read-only, fail-closed validation of durable cloud qualification evidence.

This module deliberately has no filesystem deletion or retirement authority.
"""
import hashlib
import json
import sqlite3
from contextlib import closing
from pathlib import Path

from .drive_archive_retirement_plan import plan


def canonical_evidence(row):
    if len(row.get("candidates", ())) != 1:
        raise ValueError("exactly one archive candidate required")
    return json.dumps(
        {"identity": row["identity"], "candidate": row["candidates"][0]},
        sort_keys=True, separators=(",", ":"),
    )


def evidence_fingerprint(row):
    return hashlib.sha256(canonical_evidence(row).encode("utf-8")).hexdigest()


def inspect_qualification(ledger, catalog, remote, stream, shard, database):
    """Check stored evidence against current roster; never grant deletion."""
    roster = plan(ledger, catalog, stream)
    matches = [r for r in roster["shards"] if r["shard"] == shard]
    if len(matches) != 1:
        return {"state": "ROSTER_MISSING_OR_AMBIGUOUS", "deletion_allowed": False}
    try:
        expected = canonical_evidence(matches[0])
    except (KeyError, TypeError, ValueError):
        return {"state": "CANDIDATE_AMBIGUOUS", "deletion_allowed": False}
    path = Path(database)
    if not path.is_file():
        return {"state": "EVIDENCE_MISSING", "deletion_allowed": False}
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            db.execute("BEGIN")
            row = db.execute(
                "SELECT evidence FROM qualified_readbacks WHERE stream=? AND shard=? AND remote=?",
                (stream, shard, remote.rstrip("/")),
            ).fetchone()
    except sqlite3.Error:
        return {"state": "EVIDENCE_UNREADABLE", "deletion_allowed": False}
    if row is None:
        return {"state": "EVIDENCE_MISSING", "deletion_allowed": False}
    if row[0] != expected:
        return {"state": "EVIDENCE_STALE", "deletion_allowed": False}
    return {"state": "EVIDENCE_MATCHED_READ_ONLY",
            "fingerprint": evidence_fingerprint(matches[0]),
            "deletion_allowed": False}
