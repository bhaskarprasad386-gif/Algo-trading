"""Exact journal sequence envelopes for opt-in embedded projection consumers.

Filtered matching rows are not a complete ExternalReplayPage. Prefix end
also includes filtered rows. A sink must persist its own stream identity and
idempotent decision receipts before returning; the hub's legacy cursor alone
does not establish cross-process stream identity or atomic sample persistence.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
import re

from .contracts import MarketDataRecord
from .shared_admission_roster import AdmissionRosterStamp, extract_preflight_roster


@dataclass(frozen=True)
class SequencedProjectionObservation:
    sequence: int
    record: MarketDataRecord
    preflight_roster: AdmissionRosterStamp | None


@dataclass(frozen=True)
class SequencedProjectionPrefix:
    stream_id: str
    after_sequence: int
    next_sequence: int
    committed_sequence: int
    observations: tuple[SequencedProjectionObservation, ...]


def sequenced_observation(row, record):
    sequence = row.sequence
    if type(sequence) is not int or not 0 < sequence < 2**63:
        raise RuntimeError("invalid projection arrival sequence")
    # Legacy embedded replay returns opaque payload; extract only trusted
    # producer stamp from the durable row, not the current roster.
    return SequencedProjectionObservation(
        sequence, replace(record, payload={}), extract_preflight_roster(row.payload),
    )


def projection_prefix(manifest, after, end, observations, expected_stream=None):
    if type(manifest) is not dict:
        raise RuntimeError("sequenced projection committed manifest unavailable")
    stream = manifest.get("stream_id")
    committed = manifest.get("committed_sequence")
    if (not isinstance(stream,str) or not re.fullmatch(r"[0-9a-f]{32}",stream)
            or (expected_stream is not None and stream != expected_stream)
            or any(type(value) is not int for value in (after,end,committed))
            or not 0 <= after < end <= committed < 2**63):
        raise RuntimeError("sequenced projection stream or committed prefix mismatch")
    previous = after
    for observation in observations:
        if not previous < observation.sequence <= end:
            raise RuntimeError("sequenced projection observation order mismatch")
        previous = observation.sequence
    return SequencedProjectionPrefix(stream,after,end,committed,observations)
