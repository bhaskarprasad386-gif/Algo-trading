"""Loopback HTTP load fixture: client CPU is not charged to the API budget.

The spawned server runs the actual ASGI API and its process-wide CPU limiter.
A separate spawned client reads and validates every response. Both inherit the
same benchmark CPU affinity; only the server owns the projection budget.
"""
from __future__ import annotations

import asyncio
import socket
from time import monotonic


# All-run counters [0:4], server pacing metrics [4:14], ingress-only [14:18].
COUNTER_COUNT = 18
INGRESS_OFFSET = 14


def record_response(counters, window_start, requested_at, slot, complete=False):
    """Count validated responses, excluding requests started before ingress."""
    if slot not in (0, 2, 3) or (complete and slot != 0):
        raise ValueError("invalid API benchmark response counter")
    with counters.get_lock():
        counters[slot] += 1
        if complete:
            counters[1] += 1
        start = window_start.value
        if start > 0 and requested_at >= start:
            counters[INGRESS_OFFSET + slot] += 1
            if complete:
                counters[INGRESS_OFFSET + 1] += 1


def freeze_ingress(counters, window_start):
    """Freeze before durable catch-up; the elapsed interval includes any overrun."""
    with counters.get_lock():
        start = window_start.value
        if start <= 0:
            raise ValueError("API ingress window is not open")
        elapsed = max(.001, monotonic() - start)
        window_start.value = 0.
        return tuple(counters[INGRESS_OFFSET:]) + tuple(counters[4:INGRESS_OFFSET]), elapsed


async def serve_pressure_app(app, port, ready, stop, counters):
    """Real HTTP on an ephemeral loopback socket, with bounded shutdown."""
    import uvicorn

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        config = uvicorn.Config(
            app, host="127.0.0.1", port=0, log_level="warning",
            access_log=False, lifespan="on", timeout_graceful_shutdown=2,
        )
        server = uvicorn.Server(config)
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError("projection HTTP server did not start")
                await asyncio.sleep(.01)
            port.value = listener.getsockname()[1]
            ready.set()
            while not stop.is_set():
                if task.done():
                    await task
                    raise RuntimeError("projection HTTP server exited unexpectedly")
                pacing = app.state.projection_cpu_budget
                if pacing is not None:
                    sample = pacing.snapshot()
                    with counters.get_lock():
                        counters[4:11] = [
                            sample["pause_requests"], sample["wait_timeouts"],
                            round(sample["fraction_of_one_core"] * 10000),
                            sample["pressure_samples"], sample["pressure_failures"],
                            sample["budget_changes"], sample["refresh_deferrals"],
                        ]
                        if "shared_samples" in sample:
                            counters[11] = sample["shared_samples"]
                            counters[12] = sample["shared_failures"]
                            counters[13] = max(counters[13], counters[6])
                await asyncio.sleep(.05)
        finally:
            server.should_exit = True
            await task


def api_pressure_client(port, ready, stop, counters, window_start):
    """Eight bounded polling clients plus liveness, as in the original fixture."""
    import httpx

    async def exercise():
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", trust_env=False,
            timeout=5., limits=httpx.Limits(max_connections=9, max_keepalive_connections=9),
        ) as client:
            async def poll():
                while not stop.is_set():
                    requested_at = monotonic()
                    response = await client.get("/api/v1/market-data/external/latest")
                    if response.status_code == 200:
                        data = response.json()
                        assert data["live_orders"] == "OFF"
                        record_response(counters, window_start, requested_at, 0,
                                        complete=len(data["records"]) == 52)
                        ready.set()
                    elif response.status_code == 503:
                        record_response(counters, window_start, requested_at, 2)
                    else:
                        raise RuntimeError(f"unexpected API response {response.status_code}")
                    await asyncio.sleep(.005)

            async def health():
                while not stop.is_set():
                    requested_at = monotonic()
                    response = await client.get("/health/live")
                    assert response.status_code == 200
                    record_response(counters, window_start, requested_at, 3)
                    await asyncio.sleep(.05)

            # On shutdown, a concurrent server shutdown can close an in-flight
            # request. Never mask a transport error during the measured run.
            try:
                await asyncio.gather(*(poll() for _ in range(8)), health())
            except httpx.TransportError:
                if not stop.is_set():
                    raise

    asyncio.run(exercise())
