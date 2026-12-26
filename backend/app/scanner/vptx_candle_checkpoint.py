"""Private bounded indicator checkpoint. Never restore alerts or trade episodes.

A restart may recover indicator accumulators only when the same producer,
contract, provider epoch and IST source date have a contiguous accepted ring
from the exact saved cursor through the current source-ordered tip.
"""
from collections import deque
from hashlib import sha256
import json
from pathlib import Path

from app.scanner.vptx_candle_context import (
    BAR_MS, BB_PERIOD, BASELINE_PERIOD, RSI_PERIOD,
)
from app.scanner.vptx_entry_evidence import finite
from app.scanner.vptx_live_advanced import AdvancedEntry, source_day
from app.scanner.vptx_live_mailbox import read_snapshot, write_snapshot

PATH = Path("/var/lib/algo-vptx/candle-context.json")
MAX_BYTES = 8192
SCHEMA = 2
SYMBOLS = ("NIFTY", "BANKNIFTY")


def source_ms(row):
    value = row.get("timestamp_ns")
    if type(value) is not int or value <= 0:
        raise ValueError("invalid source timestamp")
    return value // 1_000_000


def signature(row):
    return [row.get("key"), row.get("session"),
            row.get("canonical_ns") or row.get("timestamp_ns"),
            row.get("received_ns") or 0, row.get("sequence") or 0,
            source_ms(row), row.get("price")]


def checksum(payload):
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"),
                             allow_nan=False).encode()).hexdigest()


def load(path):
    try:
        envelope = read_snapshot(path, max_bytes=MAX_BYTES)
        payload = envelope["payload"]
        if (envelope["sha256"] != checksum(payload) or
                type(payload["version"]) is not int or payload["version"] != SCHEMA or
                not isinstance(payload["symbols"], dict)):
            return {}
        return {s: payload["symbols"][s] for s in SYMBOLS if s in payload["symbols"]}
    except (OSError, ValueError, KeyError, TypeError, OverflowError, RecursionError):
        return {}


def save(path, symbols):
    payload = {"version": SCHEMA, "symbols": symbols}
    write_snapshot(path, {"payload": payload, "sha256": checksum(payload)}, max_bytes=MAX_BYTES)


def capture(context, generation, cursor, tip):
    """Capture only if the advanced context and accepted cursor agree."""
    if context is None or cursor is None or not generation:
        return None
    c = context.candle
    anchor = signature(cursor)
    if (not anchor[0] or not anchor[1] or anchor != signature(tip) or
            context.last_source_ms != anchor[5] or c.close != anchor[6] or
            c.bucket != anchor[5] // BAR_MS):
        return None
    return {"generation": generation, "ordinal": cursor["ordinal"],
            "anchor": anchor, "bucket": c.bucket, "close": c.close,
            "observed_session_bridge": context.observed_session_bridge,
            "closes": list(c.closes), "widths": list(c.widths),
            "seed": [list(pair) for pair in c.seed],
            "avg": list(c.avg) if c.avg is not None else None}


def _numbers(values, capacity, *, positive=False):
    if (not isinstance(values, list) or len(values) > capacity or
            not all(finite(x) and (x > 0 if positive else x >= 0) for x in values)):
        raise ValueError("invalid checkpoint values")
    return values


def _pair(values):
    if len(_numbers(values, 2)) != 2:
        raise ValueError("invalid RSI pair")
    return tuple(values)


def restore(entry, generation, ring, tip, *, allow_session_change=False):
    """Return a new context or None. No historical entry/episode survives."""
    try:
        if not isinstance(entry, dict) or entry["generation"] != generation or not ring:
            return None
        ordinal = entry["ordinal"]
        if type(ordinal) is not int or ordinal <= 0:
            return None
        start = ordinal - ring[0]["ordinal"]
        if not 0 <= start < len(ring):
            return None
        anchor = entry["anchor"]
        if anchor != signature(ring[start]) or signature(ring[-1]) != signature(tip):
            return None
        if not anchor[0] or not anchor[1] or source_day(anchor[5]) != source_day(source_ms(tip)):
            return None
        if not finite(entry["close"]) or entry["close"] <= 0 or entry["close"] != anchor[6]:
            return None
        if type(entry["bucket"]) is not int or entry["bucket"] != anchor[5] // BAR_MS:
            return None
        closes = _numbers(entry["closes"], BB_PERIOD, positive=True)
        widths = _numbers(entry["widths"], BASELINE_PERIOD)
        seed = entry["seed"]
        if not isinstance(seed, list) or len(seed) >= RSI_PERIOD:
            return None
        seed = [_pair(x) for x in seed]
        avg = None if entry["avg"] is None else _pair(entry["avg"])
        if ((avg is None and (len(closes) > RSI_PERIOD or len(seed) != max(0, len(closes)-1)))
                or (avg is not None and (seed or len(closes) < RSI_PERIOD+1))
                or (widths and len(closes) != BB_PERIOD)
                or (len(closes) == BB_PERIOD and not widths)):
            return None
        prior_bridge = entry.get("observed_session_bridge", False)
        if type(prior_bridge) is not bool:
            return None
        a = AdvancedEntry()
        c = a.candle
        c.bucket, c.close = entry["bucket"], entry["close"]
        c.closes = deque(closes, maxlen=BB_PERIOD)
        c.widths = deque(widths, maxlen=BASELINE_PERIOD)
        c.seed, c.avg = seed, avg
        a.observe(c.close, anchor[5])
        previous = anchor
        # Accepted continuity is NOT proof of exchange tick completeness.
        # For a live reconnect bridge only, permit exactly one new provider
        # session for the same contract, same producer and source day.
        bridged = False
        for i, row in enumerate(ring[start+1:], start=ordinal+1):
            sig = signature(row)
            if sig[1] != previous[1]:
                if (not allow_session_change or bridged or not sig[1]
                        or sig[1] != tip.get("session")):
                    return None
                bridged = True
            if (row["ordinal"] != i or sig[0] != anchor[0] or not sig[1] or
                    source_day(sig[5]) != source_day(anchor[5]) or
                    sig[2:5] <= previous[2:5] or sig[5] < previous[5] or
                    not finite(sig[6]) or sig[6] <= 0):
                return None
            a.observe(sig[6], sig[5])
            previous = sig
        # Indicator accumulators are sufficient for restart warmup. Reversal
        # episodes and lifecycle state must originate after restart.
        c.memory.clear()
        a.observed_session_bridge = prior_bridge or bridged
        a.recovery_status = ("BRIDGED_ACCEPTED_OBSERVATIONS_ONLY" if bridged
                             else "RESTORED_CONTIGUOUS_INDICATORS")
        a.bootstrap_observations = len(ring)-start
        return a
    except (ValueError, KeyError, TypeError, IndexError, OverflowError, RecursionError):
        return None

