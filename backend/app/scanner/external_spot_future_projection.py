"""Shadow-only restartable spot/futures arrival projection for isolated scanners.

Not an active contract roster, live signal source, or strategy checkpoint.
No orders, broker connections, notifications or producer mutations.
"""
from __future__ import annotations

from copy import deepcopy

from app.market_data.contracts import InstrumentType
from app.market_data.shared_index_external_projection import (
    ExternalProjectionCheckpoint, ExternalProjectionConsumer,
)
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable
from app.scanner.vptx_live_mailbox import _compact

CONTRACT = "scanner-spot-future-arrivals-v1"
WINDOW = 32
LANES = tuple(f"{symbol}:{kind}" for symbol in ("NIFTY", "BANKNIFTY")
              for kind in ("index", "future"))


def _initial():
    return {"last_sequence": 0, "observations": 0, "options_skipped": 0,
            "receipt_only": True,
            "lanes": {name: {"observations": 0, "rows": []} for name in LANES}}


def reduce_spot_future(page, prior):
    """Pure bounded arrival reducer; cursor and projection commit atomically."""
    if not prior and page.after_sequence != 0:
        raise ExternalReplayUnavailable("missing scanner projection predecessor")
    state = deepcopy(prior) if prior else _initial()
    if state["last_sequence"] != page.after_sequence or set(state["lanes"]) != set(LANES):
        raise ExternalReplayUnavailable("scanner projection predecessor mismatch")
    if not page.observations:
        raise ExternalReplayUnavailable("empty scanner projection page")
    # Legacy prefixes are readable, but cannot be labelled receipt-proven.
    # Conservative across all shards; once false it never becomes true.
    state["receipt_only"] = state["receipt_only"] and bool(page.shards) and all(
        len(shard) == 5 and shard[4] is not None and shard[4] <= page.after_sequence
        for shard in page.shards
    )
    previous = page.after_sequence
    for observation in page.observations:
        seq, record = observation.sequence, observation.record
        if type(seq) is not int or not previous < seq <= page.committed_sequence:
            raise ExternalReplayUnavailable("scanner projection sequence regression")
        previous = seq
        state["observations"] += 1
        if record.instrument_type is InstrumentType.OPTION:
            state["options_skipped"] += 1
            continue
        if record.instrument_type not in (InstrumentType.INDEX, InstrumentType.FUTURE):
            raise ExternalReplayUnavailable("unsupported scanner projection instrument")
        lane = f"{record.underlying}:{record.instrument_type.value}"
        if lane not in state["lanes"]:
            raise ExternalReplayUnavailable("unexpected scanner projection universe")
        entry = state["lanes"][lane]
        entry["observations"] += 1
        # Keep arrival order, including equal/older exchange timestamps.
        # Keep identity on each row: never infer active contract or session
        # from a late observation. Actual strategy attachment is separate.
        entry["rows"].append({"journal_sequence": seq, **_compact(record)})
        if len(entry["rows"]) > WINDOW:
            del entry["rows"][:-WINDOW]
    state["last_sequence"] = previous
    return state


def open_shadow_projection(reader, directory, name="scanner-spot-future-shadow", *, page_size=128):
    """Open a private leased FULL-sync projection; caller owns its lifetime."""
    checkpoint = ExternalProjectionCheckpoint(directory, name, reducer_contract=CONTRACT)
    try:
        consumer = ExternalProjectionConsumer(reader, checkpoint, page_size=page_size)
    except BaseException:
        checkpoint.close()
        raise
    return consumer, checkpoint
