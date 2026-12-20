"""Run two identical read-only requests and compare projected row fingerprints."""
import hashlib
import json
import resource
import time

from .data_gateway import BlockCache, fetch


def benchmark(state, *, guard, **query):
    runs = []
    for _ in range(2):
        cache = BlockCache(state)
        start = time.monotonic()
        digest = hashlib.sha256()
        counts = {}
        for day, rows in fetch(state, guard=guard, cache=cache, **query):
            counts[day] = counts.get(day, 0)+len(rows)
            for row in rows:
                digest.update(json.dumps([day,row], separators=(",",":"), sort_keys=True,
                                         allow_nan=False).encode()+b"\n")
        runs.append(dict(seconds=time.monotonic()-start, rows=counts,
                         result_sha256=digest.hexdigest(), downloaded_bytes=cache.download_bytes,
                         disk_hits=cache.hits, process_peak_kib=resource.getrusage(
                             resource.RUSAGE_SELF).ru_maxrss))
    if not runs[0]["rows"] or runs[0]["result_sha256"] != runs[1]["result_sha256"]:
        raise ValueError("empty or inconsistent benchmark")
    return runs
