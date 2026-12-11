"""Opt-in IV replay parity evidence, not the live IV sampler or signal engine.

The reducer consumes globally ordered accepted observations, including multiple
different ticks with identical exchange timestamps. State is bounded, and its
cursor is committed atomically by ExternalProjectionCheckpoint. No external
side effects or mutable latest-roster filtering of historical data.
"""
from __future__ import annotations

from datetime import date
from hashlib import sha256
import json
import re

from app.market_data.contracts import InstrumentType
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable
from app.market_data.shared_index_external_projection import (
    ExternalProjectionCheckpoint, ExternalProjectionConsumer,
)

CONTRACT = "iv-replay-audit-v1"
STREAMS = ("NIFTY", "BANKNIFTY")
ZERO_DIGEST = "0" * 64


def _empty():
    return {"count": 0, "last_sequence": 0, "digest": ZERO_DIGEST}


def _nat(value):
    return type(value) is int and 0 <= value < 2**63


def _validate_row(row, cursor):
    if (type(row) is not dict or set(row) != {"count", "last_sequence", "digest"}
            or not _nat(row["count"]) or not _nat(row["last_sequence"])
            or not row["count"] <= row["last_sequence"] <= cursor
            or not isinstance(row["digest"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", row["digest"])
            or (row["count"] == 0 and row != _empty())):
        raise ExternalReplayUnavailable("invalid IV audit predecessor")


def reduce_iv_replay(page, prior):
    """Pure reducer; hash canonical option observations in arrival order.

    Audit all recorded NIFTY/BANKNIFTY options across expiry/ATM rotations.
    This does not reconstruct historical attachment decisions; those require
    a separately durable roster timeline. No exchange timestamp age gate.
    """
    after = page.after_sequence
    if not _nat(after) or not _nat(page.committed_sequence) or after > page.committed_sequence:
        raise ExternalReplayUnavailable("invalid IV audit page cursor")
    if prior == {} and after == 0:
        state = {"cursor": 0, "total": 0, "other": 0,
                 "chains": {name: _empty() for name in STREAMS}}
    else:
        if (type(prior) is not dict or set(prior) != {"cursor", "total", "other", "chains"}
                or not _nat(prior["cursor"]) or prior["cursor"] != after
                or not _nat(prior["total"]) or not _nat(prior["other"])
                or prior["total"] > after or type(prior["chains"]) is not dict
                or set(prior["chains"]) != set(STREAMS)):
            raise ExternalReplayUnavailable("invalid IV audit predecessor cursor")
        for row in prior["chains"].values():
            _validate_row(row, after)
        if prior["total"] != prior["other"] + sum(row["count"] for row in prior["chains"].values()):
            raise ExternalReplayUnavailable("IV audit predecessor count mismatch")
        state = {**prior, "chains": {name: dict(row) for name, row in prior["chains"].items()}}
    if not page.observations:
        raise ExternalReplayUnavailable("empty IV audit materialization")
    previous = after
    for observation in page.observations:
        seq, record = observation.sequence, observation.record
        if not _nat(seq) or not previous < seq <= page.committed_sequence:
            raise ExternalReplayUnavailable("IV audit arrival sequence regression")
        previous = seq
        state["total"] += 1
        if record.instrument_type is not InstrumentType.OPTION or record.underlying not in STREAMS:
            state["other"] += 1
            continue
        key = record.instrument
        try:
            expiry = date.fromisoformat(record.expiry)
        except (ValueError, TypeError) as exc:
            raise ExternalReplayUnavailable("invalid IV audit expiry") from exc
        if (key.exchange != "NFO" or key.segment != "NFO" or not key.token.strip()
                or record.timestamp_ns <= 0 or record.strike is None or record.strike <= 0
                or record.option_type is None or expiry.isoformat() != record.expiry):
            raise ExternalReplayUnavailable("invalid IV audit option identity")
        # Include normalized observation fields and arrival sequence, never
        # opaque broker payloads. Same timestamp is not a duplicate key.
        canonical = record.as_dict()
        canonical.pop("payload", None)
        encoded = json.dumps([seq, canonical], sort_keys=True, separators=(",", ":"),
                             ensure_ascii=True, allow_nan=False).encode("ascii")
        row = state["chains"][record.underlying]
        row["digest"] = sha256(bytes.fromhex(row["digest"]) + encoded).hexdigest()
        row["count"] += 1
        row["last_sequence"] = seq
    state["cursor"] = previous
    return state


def open_iv_replay_audit(reader, directory, *, name="iv-replay-audit", page_size=128):
    """Explicit shadow-only factory. Caller owns and must close checkpoint."""
    checkpoint = ExternalProjectionCheckpoint(directory, name, reducer_contract=CONTRACT)
    try:
        consumer = ExternalProjectionConsumer(reader, checkpoint, page_size=page_size)
    except BaseException:
        checkpoint.close()
        raise
    return consumer, checkpoint
