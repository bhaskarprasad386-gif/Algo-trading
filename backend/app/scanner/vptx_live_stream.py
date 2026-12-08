"""Read-only browser push; one mailbox reader, one slot per subscriber.

No broker, shared page-push queue, database or strategy computations. A slow
client cannot block the sampler or accumulate historical frames.
"""
from __future__ import annotations

import asyncio
import anyio
import json
import os
import time
from urllib.parse import urlparse

from fastapi import WebSocket, WebSocketDisconnect
from app.core.bounded_read_executor import BoundedReadExecutor

SAMPLE_SECONDS = .5
SEND_TIMEOUT = 1.0
MAX_CLIENTS = 16
MAX_FRAME_BYTES = 2 * 1024 * 1024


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
        self.executor = BoundedReadExecutor("mailbox-live-hub", 1)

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
        text = json.dumps(result, allow_nan=False, separators=(",", ":"))
        if len(text.encode()) > MAX_FRAME_BYTES:
            raise ValueError("live projection frame exceeds byte budget")
        return result, text

    async def _sample(self):
        # Do not consume the backend's default executor (used by other routes).
        try:
            while self.clients:
                started = time.monotonic()
                try:
                    result, text = await self.executor.run(self._read_encoded, timeout=.75)
                except Exception:
                    result = self.unavailable()
                    text = json.dumps(result, separators=(",", ":"))
                self.publish((time.monotonic(), result.get("generation"), result.get("scanner_active"), text))
                await asyncio.sleep(max(.1, SAMPLE_SECONDS - (time.monotonic() - started)))
        finally:
            self.task = None


async def serve_live(websocket: WebSocket, read, generation, unavailable, *, hub_name="vptx_live_hub"):
    if not _origin_allowed(websocket):
        await websocket.close(code=1008)
        return
    # Scope the hub to the serving application/event loop. No live reads occur
    # while no browsers are subscribed; reconnects never replay a cached frame.
    state = websocket.app.state
    hub = getattr(state, hub_name, None)
    if hub is None:
        hub = LiveHub(read, unavailable)
        setattr(state, hub_name, hub)
    queue = hub.subscribe()
    if queue is None:
        await websocket.close(code=1013)
        return
    receive = pending = None
    disconnected = False
    try:
        await asyncio.wait_for(websocket.accept(), timeout=SEND_TIMEOUT)
        receive = asyncio.create_task(websocket.receive())
        pending = asyncio.create_task(queue.get())
        while True:
            done, _ = await asyncio.wait({receive, pending}, return_when=asyncio.FIRST_COMPLETED)
            if receive in done:
                # A peer disconnect is already terminal; do not send a second
                # close frame. Application messages still receive a close.
                disconnected = receive.result().get("type") == "websocket.disconnect"
                break
            if pending in done:
                sampled, epoch, active, text = pending.result()
                # A queued frame from a retired shared-runner generation is
                # not actionable even if the file read was valid earlier.
                if active and (not epoch or epoch != generation()):
                    text = json.dumps(unavailable(), separators=(",", ":"))
                await asyncio.wait_for(websocket.send_text(text), timeout=SEND_TIMEOUT)
                pending = asyncio.create_task(queue.get())
    except (WebSocketDisconnect, asyncio.CancelledError):
        # The subscription owns no mutation. Cancellation of a browser
        # connection is terminal, including ASGI disconnect/shutdown races.
        disconnected = True
    except (TimeoutError, RuntimeError):
        pass
    finally:
        hub.unsubscribe(queue)
        tasks = [task for task in (receive, pending) if task is not None]
        for task in tasks:
            task.cancel()
        try:
            # Starlette may cancel the route's AnyIO scope as soon as
            # disconnect is delivered. Drain child tasks without allowing
            # repeated level-cancellation to escape the endpoint cleanup.
            with anyio.CancelScope(shield=True):
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
                if not disconnected:
                    await asyncio.wait_for(websocket.close(), timeout=SEND_TIMEOUT)
        except (WebSocketDisconnect, RuntimeError, TimeoutError, asyncio.CancelledError):
            pass
