"""Offline benchmark: repeated polling of one realistic nested telemetry snapshot.

Run: PYTHONPATH=backend taskset -c 0,1 python backend/benchmarks/benchmark_snapshot_http.py
No broker, DB, network server, or strategy is initialized.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import statistics
import time

import httpx
from fastapi import FastAPI
from fastapi.encoders import jsonable_encoder
from starlette.responses import JSONResponse

from app.core.snapshot_http_response import SnapshotResponsePlane
from app.market_data.dashboard_snapshot_cache import BoundedSnapshotCache, cached_snapshot


def payload(size: int) -> dict:
    # Fixed nested synthetic rows; no market data or credentials.
    return {
        "status": "ok",
        "live_orders": "OFF",
        "records": [{
            "symbol": f"INSTRUMENT-{i:05d}",
            "provenance": {"group": f"3:{i % 3}", "sequence": i, "source": "synthetic"},
            "metrics": {f"field_{n}": n * 0.125 + i for n in range(12)},
            "samples": [i, i + 1, i + 2],
        } for i in range(size)],
    }


def percentile(values: list[float], q: float) -> float:
    return sorted(values)[max(0, math.ceil(len(values) * q) - 1)]


def run_encoding_benchmark(data: dict, requests: int) -> dict:
    before = BoundedSnapshotCache(ttl_seconds=60, max_stale_seconds=120)
    after = BoundedSnapshotCache(ttl_seconds=60, max_stale_seconds=120, encode_http=True)
    before.get(lambda: data)
    after.get_http_body(lambda: data)
    old, new = [], []
    for _ in range(requests):
        start = time.process_time()
        legacy_body = JSONResponse(content=jsonable_encoder(before.get(lambda: data))).body
        old.append(time.process_time() - start)
        start = time.process_time()
        encoded_body = after.get_http_body(lambda: data)
        new.append(time.process_time() - start)
    # Dynamic cache age may differ; require exact equivalence of all other data.
    legacy_value, encoded_value = json.loads(legacy_body), json.loads(encoded_body)
    legacy_value.pop("_snapshot_cache")
    encoded_value.pop("_snapshot_cache")
    assert legacy_value == encoded_value
    return {
        "requests": requests, "body_bytes": len(encoded_body),
        "before_total_cpu_ms": round(sum(old) * 1000, 3),
        "after_total_cpu_ms": round(sum(new) * 1000, 3),
        "before_median_cpu_ms": round(statistics.median(old) * 1000, 4),
        "after_median_cpu_ms": round(statistics.median(new) * 1000, 4),
    }


async def run_asgi_benchmark(data: dict, requests: int, *, optimized: bool) -> dict:
    app = FastAPI()
    if optimized:
        plane = SnapshotResponsePlane("benchmark", 2)

        @plane.route(app, "/detail")
        @cached_snapshot(ttl_seconds=60, max_stale_seconds=120, encode_http=True)
        def detail():
            return data
    else:
        @app.get("/detail")
        @cached_snapshot(ttl_seconds=60, max_stale_seconds=120)
        def detail():
            return data

    @app.get("/health/live")
    async def live():
        return {"status": "ok"}

    lags, health_latencies = [], []
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/detail")).status_code == 200
        running = True

        async def heartbeat():
            loop = asyncio.get_running_loop()
            while running:
                deadline = loop.time() + .005
                await asyncio.sleep(.005)
                lags.append(max(0., loop.time() - deadline) * 1000)
                started = time.perf_counter()
                assert (await client.get("/health/live")).status_code == 200
                health_latencies.append((time.perf_counter() - started) * 1000)

        task = asyncio.create_task(heartbeat())
        start = time.perf_counter()
        try:
            for _ in range(requests):
                result = await client.get("/detail")
                assert result.status_code == 200 and result.json()["live_orders"] == "OFF"
        finally:
            running = False
            await task
        elapsed = time.perf_counter() - start
    return {
        "requests": requests, "elapsed_ms": round(elapsed * 1000, 3),
        "heartbeat_samples": len(lags),
        "heartbeat_p99_ms": round(percentile(lags, .99), 3),
        "heartbeat_max_ms": round(max(lags), 3),
        "health_p99_ms": round(percentile(health_latencies, .99), 3),
    }


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--rows", type=int, default=800)
    args.add_argument("--requests", type=int, default=100)
    parsed = args.parse_args()
    if parsed.rows < 1 or parsed.requests < 1:
        args.error("positive rows and requests required")
    source = payload(parsed.rows)
    print(json.dumps({
        "encoding": run_encoding_benchmark(source, parsed.requests),
        "asgi_before": asyncio.run(run_asgi_benchmark(source, parsed.requests, optimized=False)),
        "asgi_after": asyncio.run(run_asgi_benchmark(source, parsed.requests, optimized=True)),
    }, indent=2))


if __name__ == "__main__":
    main()
