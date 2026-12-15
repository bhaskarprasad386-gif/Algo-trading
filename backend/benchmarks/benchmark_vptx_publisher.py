#!/usr/bin/env python3
"""V1 wire parity and steady-state encoding cost; no market/network dependencies."""
import argparse
import json
from statistics import median
from time import process_time
from types import SimpleNamespace

from app.scanner.vptx_live_mailbox import TapeFrameEncoder, _compact, MAX_FEED_BYTES, SOURCE

LANES = [(symbol, kind) for symbol in ("NIFTY", "BANKNIFTY") for kind in ("index", "future")]


def record(lane, n):
    stamp = 1796619600000000000 + n * 1000000
    return SimpleNamespace(instrument=SimpleNamespace(value=":".join(lane)),
        provider_session_id="provider:session", exchange_timestamp_ns=stamp,
        timestamp_ns=stamp, provider_sequence_number=n, received_at_wall_ns=stamp,
        ltp=25000 + n / 20, bid=24999.95, ask=25000.05, bid_qty=100,
        ask_qty=200, volume=n * 50, oi=1000, expiry=None)


def frame(start=0):
    arrivals = {lane: [(i + 1, record(lane, i)) for i in range(start, start + 512)] for lane in LANES}
    return {"enabled": True, "generation": 1, "arrivals": arrivals,
            "tapes": {lane: [r for _, r in rows[-180:]] for lane, rows in arrivals.items()}}


def advance(snapshot, i):
    for lane in LANES:
        r = record(lane, 512 + i)
        snapshot["arrivals"][lane] = snapshot["arrivals"][lane][1:] + [(513 + i, r)]
        snapshot["tapes"][lane] = snapshot["tapes"][lane][1:] + [r]


def baseline(snapshot, header):
    return json.dumps({**header,
        "tapes": {s: {k: [_compact(r) for r in snapshot["tapes"].get((s, k), ())]
                        for k in ("index", "future")} for s in ("NIFTY", "BANKNIFTY")},
        "arrivals": {s: {k: [{"ordinal": n, **_compact(r)} for n, r in snapshot["arrivals"].get((s, k), ())]
                           for k in ("index", "future")} for s in ("NIFTY", "BANKNIFTY")}},
        separators=(",", ":"), allow_nan=False).encode()


def benchmark(rounds):
    snapshot = frame()
    encoder = TapeFrameEncoder()
    header = {"version": 1, "source": SOURCE, "enabled": True, "generation": "test:1",
              "published_at_ms": 1796619600000, "journal_path": None}
    assert encoder.encode(snapshot, encoder.signature_for(snapshot), header) == baseline(snapshot, header)
    costs = {"full_encode": [], "cached_encode": [], "heartbeat": []}
    for i in range(rounds):
        advance(snapshot, i)
        start = process_time()
        original = baseline(snapshot, header)
        costs["full_encode"].append((process_time() - start) * 1000)
        start = process_time()
        encoded = encoder.encode(snapshot, encoder.signature_for(snapshot), header)
        costs["cached_encode"].append((process_time() - start) * 1000)
        assert encoded == original and len(encoded) <= MAX_FEED_BYTES
        header["published_at_ms"] += 1000
        start = process_time()
        heartbeat = encoder.encode(snapshot, encoder.signature_for(snapshot), header)
        costs["heartbeat"].append((process_time() - start) * 1000)
        assert heartbeat == baseline(snapshot, header)
        assert len(encoder.records) == 4 * 512
    return {"synthetic": True, "rounds": rounds, "wire_parity": True,
            "bytes_per_frame": len(encoded), "new_records_per_frame": 4,
            "median_cpu_ms": {k: round(median(v), 3) for k, v in costs.items()},
            "speedup": round(median(costs["full_encode"]) / median(costs["cached_encode"]), 2)}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rounds", type=int, default=20)
    args = p.parse_args()
    if not 1 <= args.rounds <= 200:
        p.error("rounds must be 1–200")
    print(json.dumps(benchmark(args.rounds), indent=2))
