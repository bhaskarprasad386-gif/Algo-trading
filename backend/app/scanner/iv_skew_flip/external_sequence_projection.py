"""Bounded sequence-aware IV input projection, for offline/shadow parity only.

The canonical journal is the full history. This private checkpoint contains
only the most recent accepted option observations by arrival order and a
whole-prefix audit digest. Never infer a past attachment roster or native IV
capture from a current mailbox. No live signal or order authority.
"""
from __future__ import annotations

from collections import deque
import re

from app.market_data.contracts import InstrumentType
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable
from app.market_data.shared_index_external_projection import (
    ExternalProjectionCheckpoint, ExternalProjectionConsumer,
)
from .external_replay_audit import STREAMS, reduce_iv_replay

CONTRACT = "iv-sequence-projection-v1"
WINDOW_PER_INDEX = 64
_FIELDS = (
    "exchange", "segment", "token", "symbol", "underlying", "expiry", "strike",
    "option_type", "timestamp_ns", "exchange_timestamp_ns", "received_at_wall_ns",
    "received_at_monotonic_ns", "provider_sequence_number", "provider_session_id",
    "ltp", "bid", "ask", "bid_qty", "ask_qty", "oi", "volume", "lot_size", "tick_size",
)


def _nat(value):
    return type(value) is int and 0 <= value < 2**63


def _stream(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value) is not None


def reduce_sequence_projection(page, prior):
    if not _stream(page.stream_id):
        raise ExternalReplayUnavailable("invalid IV projection stream")
    if prior == {} and page.after_sequence == 0:
        audit = {}
        previous = {symbol: [] for symbol in STREAMS}
    else:
        if (type(prior) is not dict or set(prior) != {"stream_id", "audit", "recent"}
                or prior["stream_id"] != page.stream_id
                or type(prior["recent"]) is not dict
                or set(prior["recent"]) != set(STREAMS)
                or type(prior["audit"]) is not dict):
            raise ExternalReplayUnavailable("invalid IV projection predecessor")
        audit = prior["audit"]
        previous = prior["recent"]

    # Validate the full-prefix cursor and accepted observations before
    # materializing any window. A failed reducer has no external side effects.
    next_audit = reduce_iv_replay(page, audit)
    windows = {}
    for symbol in STREAMS:
        rows = previous[symbol]
        if type(rows) is not list or len(rows) > WINDOW_PER_INDEX:
            raise ExternalReplayUnavailable("invalid IV projection window")
        if audit:
            stats = audit["chains"][symbol]
            if len(rows) != min(stats["count"], WINDOW_PER_INDEX):
                raise ExternalReplayUnavailable("IV projection window cardinality mismatch")
        last = 0
        copied = []
        for row in rows:
            if (type(row) is not dict or set(row) != {"sequence", *_FIELDS}
                    or not _nat(row["sequence"]) or not last < row["sequence"] <= page.after_sequence
                    or row["underlying"] != symbol or row["exchange"] != "NFO"
                    or row["segment"] != "NFO" or row["option_type"] not in ("CE", "PE")):
                raise ExternalReplayUnavailable("invalid IV projection window row")
            last = row["sequence"]
            copied.append(dict(row))
        if audit and last != audit["chains"][symbol]["last_sequence"]:
            raise ExternalReplayUnavailable("IV projection window sequence mismatch")
        windows[symbol] = deque(copied, maxlen=WINDOW_PER_INDEX)

    for observation in page.observations:
        record = observation.record
        if record.instrument_type is not InstrumentType.OPTION or record.underlying not in STREAMS:
            continue
        values = record.as_dict()
        # The pair (stream_id, sequence) is the durable identity. Source time
        # is metadata only; equal, delayed, and changed observations survive.
        windows[record.underlying].append({
            "sequence": observation.sequence, **{field: values[field] for field in _FIELDS},
        })
    return {"stream_id": page.stream_id, "audit": next_audit,
            "recent": {symbol: list(windows[symbol]) for symbol in STREAMS}}


def open_iv_sequence_projection(reader, directory, *, name="iv-sequence-projection", page_size=128):
    """Explicit private shadow checkpoint; not the production IV DB."""
    checkpoint = ExternalProjectionCheckpoint(directory, name, reducer_contract=CONTRACT)
    try:
        consumer = ExternalProjectionConsumer(reader, checkpoint, page_size=page_size)
    except BaseException:
        checkpoint.close()
        raise
    return consumer, checkpoint
