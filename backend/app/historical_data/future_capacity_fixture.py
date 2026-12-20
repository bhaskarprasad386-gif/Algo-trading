"""Offline synthetic historical-session routing and bounded-cache stress harness.

No market data, strategy, Drive, broker or live service access.
The fixture is intentionally tiny per session: it proves control flow,
not real historical throughput or realistic full-day memory pressure.
"""
import argparse
import hashlib
import json
import tempfile
from collections import OrderedDict
from pathlib import Path


def exercise(days: int, cache_limit: int = 16) -> dict:
    if days not in (30, 365):
        raise ValueError("fixture supports exactly 30 or 365 sessions")
    if not 1 <= cache_limit <= 365:
        raise ValueError("cache_limit must be between 1 and 365")
    expected = {}
    with tempfile.TemporaryDirectory(prefix="historical-fixture-") as root:
        folder = Path(root)
        # Generate deterministic synthetic archives. Never label them as real.
        for i in range(days):
            payload = json.dumps({"fixture": True, "session": i,
                                  "underlying": "NIFTY", "rows": [i]},
                                 sort_keys=True).encode()
            path = folder / f"synthetic-{i:03}.json"
            path.write_bytes(payload)
            expected[i] = hashlib.sha256(payload).hexdigest()
        cache = OrderedDict()
        max_cached = 0
        for i in list(range(days)) + list(reversed(range(days))):
            if i not in cache:
                data = (folder / f"synthetic-{i:03}.json").read_bytes()
                if hashlib.sha256(data).hexdigest() != expected[i]:
                    raise RuntimeError("fixture archive checksum mismatch")
                cache[i] = data
                if len(cache) > cache_limit:
                    cache.popitem(last=False)
            else:
                cache.move_to_end(i)
            if hashlib.sha256(cache[i]).hexdigest() != expected[i]:
                raise RuntimeError("cached fixture checksum mismatch")
            max_cached = max(max_cached, len(cache))
        assert max_cached <= cache_limit
        return {"source": "SYNTHETIC_FIXTURE", "sessions": days,
                "reads": days * 2, "sha256_verified": days * 2,
                "max_cached_sessions": max_cached,
                "cache_limit": cache_limit,
                "real_market_benchmark": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sessions", type=int, choices=(30, 365), required=True)
    parser.add_argument("--cache-limit", type=int, default=16)
    args = parser.parse_args(argv)
    print(json.dumps(exercise(args.sessions, args.cache_limit), sort_keys=True))


if __name__ == "__main__":
    main()
