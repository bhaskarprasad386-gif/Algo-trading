"""Bounded, isolated browser fan-out and fail-closed delivery."""
import asyncio
import time
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from starlette.websockets import WebSocketDisconnect

from app.scanner import vpt_x_reversal_routes as routes, vptx_live_mailbox as mailbox
from app.scanner.vptx_live_stream import LiveHub
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_live_worker import NOW, frame, state


@pytest.fixture
def live_app(tmp_path, monkeypatch):
    monkeypatch.setattr(mailbox, "RESULT_PATH", tmp_path / "result.json")
    monkeypatch.setattr(routes, "_now_ms", lambda: NOW)
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: "instance:1")
    mailbox.write_snapshot(mailbox.RESULT_PATH, LiveScanner().step(frame(), NOW))
    app = FastAPI()
    app.include_router(routes.router)
    return app


def test_websocket_push_initial_snapshot_and_generation_fence(live_app, monkeypatch):
    with TestClient(live_app) as client:
        with client.websocket_connect("/api/v1/scanner/vpt-x/live/ws") as ws:
            first = ws.receive_json()
            assert state(first)["status"] == "LIVE"
            assert first["order_routing_enabled"] is False
            monkeypatch.setattr(routes, "_live_generation_provider", lambda: "instance:2")
            # A frame already en route can precede the new epoch; the next
            # sample must clear all actionable state.
            next_frame = ws.receive_json()
            assert next_frame["scanner_active"] is False
            assert state(next_frame)["candidates"] == []
        assert not live_app.state.vptx_live_hub.clients


def test_websocket_origin_rejection_and_client_commands(live_app, monkeypatch):
    monkeypatch.setenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "")
    with TestClient(live_app) as client:
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/api/v1/scanner/vpt-x/live/ws", headers={"Origin": "https://evil.example"}):
                pass
        with client.websocket_connect("/api/v1/scanner/vpt-x/live/ws", headers={"Origin": "http://testserver"}) as ws:
            assert ws.receive_json()["scanner_active"]
            ws.send_json({"action": "subscribe", "instrument": "OTHER"})
            with pytest.raises(WebSocketDisconnect):
                ws.receive_json()


def test_shared_single_sampler_bounded_latest_only_and_idle_stop():
    async def scenario():
        calls = []
        def read():
            calls.append(time.monotonic())
            return {"generation": "a", "scanner_active": True}
        hub = LiveHub(read, lambda: {}, max_clients=2)
        a, b = hub.subscribe(), hub.subscribe()
        assert hub.subscribe() is None
        assert a.maxsize == b.maxsize == 1
        first, second = await asyncio.gather(a.get(), b.get())
        assert first == second and len(calls) == 1
        # Artificial slow reader; publishing never waits.
        hub.publish("old")
        hub.publish("new")
        assert a.qsize() == b.qsize() == 1
        assert a.get_nowait() == b.get_nowait() == "new"
        task = hub.task
        hub.unsubscribe(a)
        hub.unsubscribe(b)
        await task
        assert hub.task is None and len(calls) == 1
    asyncio.run(scenario())


def test_missing_age_does_not_gate_calculation_but_generation_does(live_app, monkeypatch):
    result = LiveScanner().step(frame(), NOW)
    result["symbols"][0]["spot_age_ms"] = None
    mailbox.write_snapshot(mailbox.RESULT_PATH, result)
    assert state(routes.live())["status"] == "LIVE"
    assert len(state(routes.live())["candidates"]) == 6
    monkeypatch.setattr(routes, "_live_generation_provider", lambda: None)
    assert routes.live()["scanner_active"] is False



def test_slow_websocket_is_evicted_without_blocking_other_clients(monkeypatch):
    from app.scanner import vptx_live_stream as stream

    async def scenario():
        monkeypatch.setattr(stream, "SEND_TIMEOUT", .05)
        app = SimpleNamespace(state=SimpleNamespace())
        messages = []
        class Socket:
            headers = {}
            def __init__(self, slow):
                self.app, self.slow, self.closed = app, slow, False
            async def accept(self):
                pass
            async def receive(self):
                await asyncio.Future()
            async def send_text(self, text):
                if self.slow:
                    await asyncio.sleep(5)
                else:
                    messages.append(text)
            async def close(self, **kwargs):
                self.closed = True
        slow, fast = Socket(True), Socket(False)
        read = lambda: {"generation": "a", "scanner_active": True}
        unavailable = lambda: {"scanner_active": False}
        slow_task = asyncio.create_task(stream.serve_live(slow, read, lambda: "a", unavailable))
        fast_task = asyncio.create_task(stream.serve_live(fast, read, lambda: "a", unavailable))
        await asyncio.wait_for(slow_task, timeout=1)
        assert slow.closed and messages and not fast_task.done()
        assert len(app.state.vptx_live_hub.clients) == 1
        fast_task.cancel()
        await asyncio.gather(fast_task, return_exceptions=True)
        if app.state.vptx_live_hub.task:
            await app.state.vptx_live_hub.task
        assert not app.state.vptx_live_hub.clients
    asyncio.run(scenario())


def test_anyio_cancellation_disconnect_cleanup_does_not_escape(monkeypatch):
    import anyio
    from app.scanner import vptx_live_stream as stream

    async def scenario():
        app = SimpleNamespace(state=SimpleNamespace())
        entered = asyncio.Event()
        class Socket:
            headers = {}
            def __init__(self):
                self.app = app
            async def accept(self):
                pass
            async def receive(self):
                await asyncio.Future()
            async def send_text(self, text):
                entered.set()
                await asyncio.Future()
            async def close(self, **kwargs):
                pass

        scope = anyio.CancelScope()
        async def route():
            with scope:
                await stream.serve_live(Socket(), lambda: {"generation": "a", "scanner_active": True},
                                        lambda: "a", lambda: {})
            return "completed"
        task = asyncio.create_task(route())
        await asyncio.wait_for(entered.wait(), 2)
        scope.cancel()
        assert await asyncio.wait_for(task, 2) == "completed"
        assert not app.state.vptx_live_hub.clients
        if app.state.vptx_live_hub.task:
            await app.state.vptx_live_hub.task
    asyncio.run(scenario())
