#!/usr/bin/env python3
"""Full-ring idle heartbeat benchmark with exact semantic comparison."""
import argparse
import json
from statistics import median
from time import process_time

from app.scanner.vptx_feed_reader import FeedSnapshotReader
from app.scanner.vptx_live_worker import LiveScanner
from app.scanner.vptx_replay import semantic_result
from benchmarks.benchmark_vptx_incremental import make_frames


def benchmark(rounds):
    warm, frame = make_frames()
    header_keys = ("version", "source", "enabled", "generation", "published_at_ms")
    def encode(f):
        return json.dumps({**{k: f[k] for k in header_keys}, "journal_path": None,
                           "tapes": f["tapes"], "arrivals": f["arrivals"]},
                          separators=(",", ":")).encode()
    fast, full = LiveScanner(), LiveScanner()
    reader = FeedSnapshotReader()
    for f in (warm, frame):
        raw = encode(f)
        decoded, unchanged = reader.decode(raw)
        assert semantic_result(fast.step(decoded, f["published_at_ms"], unchanged_input=unchanged)) == semantic_result(full.step(json.loads(raw), f["published_at_ms"]))
    times = {"full_decode_and_scan": [], "exact_heartbeat_reuse": []}
    for n in range(rounds):
        frame["published_at_ms"] += 1000
        raw = encode(frame)
        now = frame["published_at_ms"]
        start = process_time()
        old = full.step(json.loads(raw), now)
        times["full_decode_and_scan"].append((process_time()-start)*1000)
        start = process_time()
        decoded, unchanged = reader.decode(raw)
        new = fast.step(decoded, now, unchanged_input=unchanged)
        times["exact_heartbeat_reuse"].append((process_time()-start)*1000)
        assert unchanged and fast.last_step_idle and semantic_result(old)==semantic_result(new)
    return {"synthetic": True, "heartbeat_rounds": rounds, "frame_bytes": len(raw), "semantic_parity": True,
            "median_cpu_ms": {k: round(median(v),3) for k,v in times.items()},
            "speedup": round(median(times["full_decode_and_scan"])/median(times["exact_heartbeat_reuse"]),2)}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rounds", type=int, default=100)
    args = p.parse_args()
    if not 1 <= args.rounds <= 1000:
        p.error("rounds must be 1–1000")
    print(json.dumps(benchmark(args.rounds), indent=2))
