"""Read-only browser push; one mailbox reader, one slot per subscriber.

No broker, shared page-push queue, database or strategy computations. A slow
client cannot block the sampler or accumulate historical frames.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
import time
from urllib.parse import urlparse

from fastapi import WebSocket, WebSocketDisconnect

SAMPLE_SECONDS = .5
SEND_TIMEOUT = 1.0
MAX_CLIENTS = 16
MAX_FRAME_LAG_SECONDS = 1.0


def _origin(value):
    try:
        parsed = urlparse(value.strip())
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname
                or parsed.username is not None or parsed.password is not None
                or parsed.path not in {"", "/"} or parsed.query or parsed.fragment):
            return None
        port = parsed.port
        if port is not None and not 1 <= port <= 65535:
            return None
        return parsed.scheme, parsed.hostname.lower(), port or (443 if parsed.scheme == "https" else 80)
    except ValueError:
        return None


def _origin_allowed(websocket):
    # No import of the shared DB-backed page-push module: this path is isolated.
    # Support exact configured cross-origin frontends and the same-origin VPS.
    raw = websocket.headers.get("origin")
    if not raw:
        return True
    requested = _origin(raw)
    if requested is None:
        return False
    configured = {_origin(value) for value in os.getenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "").split(",")}
    scheme = "https" if websocket.url.scheme == "wss" else "http"
    same_origin = _origin(f"{scheme}://{websocket.url.netloc}")
    return requested == same_origin or requested in configured or requested[1] in {"localhost", "127.0.0.1", "::1"}


class LiveHub:
    def __init__(self, read, unavailable, *, max_clients=MAX_CLIENTS):
        self.read = read
        self.unavailable = unavailable
        self.max_clients = max_clients
        self.clients: set[asyncio.Queue] = set()
        self.task: asyncio.Task | None = None

    def subscribe(self):
        if len(self.clients) >= self.max_clients:
            return None
        queue = asyncio.Queue(maxsize=1)
        self.clients.add(queue)
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self._sample())
        return queue

    def unsubscribe(self, queue):
        self.clients.discard(queue)

    def publish(self, frame):
        for queue in self.clients:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(frame)

    def _read_encoded(self):
        result = self.read()
        return result, json.dumps(result, allow_nan=False, separators=(",", ":"))

    async def _sample(self):
        # Do not consume the backend's default executor (used by other routes).
        executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="vptx-page")
        try:
            loop = asyncio.get_running_loop()
            while self.clients:
                started = time.monotonic()
                try:
                    result, text = await loop.run_in_executor(executor, self._read_encoded)
                except Exception:
                    result = self.unavailable()
                    text = json.dumps(result, separators=(",", ":"))
                self.publish((time.monotonic(), result.get("generation"), result.get("scanner_active"), text))
                await asyncio.sleep(max(.1, SAMPLE_SECONDS - (time.monotonic() - started)))
        finally:
            executor.shutdown(wait=False, cancel_futures=True)
            self.task = None


async def serve_live(websocket: WebSocket, read, generation, unavailable):
    if not _origin_allowed(websocket):
        await websocket.close(code=1008)
        return
    # Scope the hub to the serving application/event loop. No live reads occur
    # while no browsers are subscribed; reconnects never replay a cached frame.
    state = websocket.app.state
    hub = getattr(state, "vptx_live_hub", None)
    if hub is None or (not hub.clients and (hub.task is None or hub.task.done())):
        hub = state.vptx_live_hub = LiveHub(read, unavailable)
    queue = hub.subscribe()
    if queue is None:
        await websocket.close(code=1013)
        return
    receive = pending = None
    try:
        await asyncio.wait_for(websocket.accept(), timeout=SEND_TIMEOUT)
        receive = asyncio.create_task(websocket.receive())
        pending = asyncio.create_task(queue.get())
        while True:
            done, _ = await asyncio.wait({receive, pending}, return_when=asyncio.FIRST_COMPLETED)
            if receive in done:
                # This endpoint is receive-only; no control commands permitted.
                break
            if pending in done:
                sampled, epoch, active, text = pending.result()
                # A queued frame from a retired shared-runner generation is
                # not actionable even if the file read was valid earlier.
                if (time.monotonic() - sampled > MAX_FRAME_LAG_SECONDS
                        or (active and (not epoch or epoch != generation()))):
                    text = json.dumps(unavailable(), separators=(",", ":"))
                await asyncio.wait_for(websocket.send_text(text), timeout=SEND_TIMEOUT)
                pending = asyncio.create_task(queue.get())
    except (WebSocketDisconnect, TimeoutError, RuntimeError):
        pass
    finally:
        hub.unsubscribe(queue)
        tasks = [task for task in (receive, pending) if task is not None]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await asyncio.wait_for(websocket.close(), timeout=SEND_TIMEOUT)
        except (WebSocketDisconnect, RuntimeError, TimeoutError):
            pass
