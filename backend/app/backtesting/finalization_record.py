"""Read-only parser for independently produced finalized archive attestations.

The record must be obtained from a trusted finalization controller, not
constructed from the candidate replay cache. This module performs no IO.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import json
import re

_DIGEST = re.compile(r"[0-9a-f]{64}\\Z")


@dataclass(frozen=True)
class FinalizationRecord:
    session: str
    manifest_sha256: str
    source: str


def parse_finalization_record(payload: bytes) -> FinalizationRecord:
    if not isinstance(payload, bytes) or len(payload) > 4096:
        raise ValueError("invalid finalization record size")
    try:
        record = json.loads(payload)
    except (UnicodeError, ValueError) as exc:
        raise ValueError("invalid finalization record JSON") from exc
    if not isinstance(record, dict) or set(record) != {
        "version", "session", "manifest_sha256", "source", "finalized"
    }:
        raise ValueError("invalid finalization record schema")
    if type(record["version"]) is not int or record["version"] != 1:
        raise ValueError("invalid finalization record version")
    if record["finalized"] is not True:
        raise ValueError("session not finalized")
    session = record["session"]
    if not isinstance(session, str):
        raise ValueError("invalid finalization session")
    try:
        parsed = date.fromisoformat(session)
    except ValueError as exc:
        raise ValueError("invalid finalization session") from exc
    if parsed.isoformat() != session:
        raise ValueError("noncanonical finalization session")
    digest = record["manifest_sha256"]
    if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
        raise ValueError("invalid finalization digest")
    source = record["source"]
    if source not in ("drive", "local"):
        raise ValueError("invalid finalization source")
    return FinalizationRecord(session, digest, source)


def finalization_maps(records: list[FinalizationRecord]):
    """Build inputs for replay_with_bound_manifest_evidence; reject duplicates."""
    if not records:
        raise ValueError("no finalized records")
    evidence = {}
    digests = {}
    for record in records:
        if not isinstance(record, FinalizationRecord):
            raise ValueError("invalid finalized record")
        if record.session in evidence:
            raise ValueError("duplicate finalized session")
        evidence[record.session] = True
        digests[record.session] = record.manifest_sha256
    return evidence, digests
