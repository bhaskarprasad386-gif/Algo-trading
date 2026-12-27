"""Loopback HTTP load fixture: client CPU is not charged to the API budget.

The spawned server runs the actual ASGI API and its process-wide CPU limiter.
A separate spawned client reads and validates every response. Both inherit the
same benchmark CPU affinity; only the server owns the projection budget.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor, as_completed
import http.client
import json
import socket
from threading import Event
from time import monotonic, process_time_ns


# All-run counters [0:4], server pacing metrics [4:14], ingress-only [14:18].
# The two final slots sample actual process CPU nanoseconds for diagnosis.
COUNTER_COUNT = 20
INGRESS_OFFSET = 14
INGRESS_END = 18
SERVER_CPU_NS = 18
CLIENT_CPU_NS = 19
MAX_RESPONSE_BYTES = 256 * 1024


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
        return tuple(counters[INGRESS_OFFSET:INGRESS_END]) + tuple(counters[4:INGRESS_OFFSET]), elapsed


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
                with counters.get_lock():
                    counters[SERVER_CPU_NS] = process_time_ns()
                    if pacing is not None:
                        sample = pacing.snapshot()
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


def read_response(connection, path):
    """Bounded standard-library HTTP exchange, including the entire body."""
    connection.request("GET", path)
    with connection.getresponse() as response:
        body = response.read(MAX_RESPONSE_BYTES + 1)
        if len(body) > MAX_RESPONSE_BYTES:
            raise RuntimeError("API response exceeds the projection size bound")
        return response.status, body


def validate_projection(body):
    """Validate every successful HTTP body; do not reuse parsed results."""
    data = json.loads(body)
    if not isinstance(data, dict) or data.get("live_orders") != "OFF":
        raise RuntimeError("projection live orders not OFF")
    records = data.get("records")
    if not isinstance(records, list):
        raise RuntimeError("projection records are not a list")
    return len(records) == 52


def api_pressure_client(port, ready, stop, counters, window_start):
    """Eight persistent HTTP/1.1 clients and a separate health connection.

    Use the standard library rather than a general async HTTP framework in
    the two-core fixture. The workload is unchanged: every request travels
    over a real socket, every body is read and every success is JSON-validated.
    There is no cache, batching, request cap, retry, or altered think time.
    """
    failed = Event()

    def poll(health=False):
        # A persistent connection is exclusively owned by this worker.
        # No proxy, no retry adapter, and no HTTP connection-pool contention.
        path = "/health/live" if health else "/api/v1/market-data/external/latest"
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5.)
        try:
            while not stop.is_set() and not failed.is_set():
                requested_at = monotonic()
                status, body = read_response(connection, path)
                if health:
                    if status != 200:
                        raise RuntimeError(f"unexpected liveness response {status}")
                    record_response(counters, window_start, requested_at, 3)
                    # Sample whole client-process CPU (including all workers).
                    with counters.get_lock():
                        counters[CLIENT_CPU_NS] = process_time_ns()
                elif status == 200:
                    complete = validate_projection(body)
                    record_response(counters, window_start, requested_at, 0, complete=complete)
                    ready.set()
                elif status == 503:
                    record_response(counters, window_start, requested_at, 2)
                else:
                    raise RuntimeError(f"unexpected API response {status}")
                failed.wait(.05 if health else .005)
        except (OSError, http.client.HTTPException):
            # Only concurrent intentional shutdown can close a socket.
            if not stop.is_set():
                raise
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=9, thread_name_prefix="api-load") as executor:
        futures = [executor.submit(poll) for _ in range(8)]
        futures.append(executor.submit(poll, True))
        try:
            for future in as_completed(futures):
                future.result()
        finally:
            failed.set()
