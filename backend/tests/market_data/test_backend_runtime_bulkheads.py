"""Fault-injection qualification of API, browser and external process isolation."""
import asyncio
from contextvars import ContextVar
import multiprocessing
import os
import socket
from threading import Event
from time import monotonic, monotonic_ns
from queue import Empty

import anyio
import httpx
import pytest

from app.core.bounded_read_executor import BoundedReadExecutor, ReadExecutorBusy, ReadExecutorTimeout
from app.core.daemon_worker import run_owned_blocking
from app.core.runtime_admission import DEFAULT_LIMITS, RuntimeAdmission, RuntimeAdmissionMiddleware
from app.core.service_watchdog import ServiceWatchdog
from app.market_data import external_projection_api as api
from app.market_data.shared_index_external_replay import ExternalDurableConsumer
from app.market_data.shared_index_process_snapshot import FeedProcessSnapshotPublisher
from tests.market_data.test_shared_index_external_replay import _DataOnlyProjection


def test_admission_owns_full_request_and_reserves_health_and_ws():
    async def scenario():
        limits = {name: 1 for name in DEFAULT_LIMITS}
        admission = RuntimeAdmission(limits)
        entered = asyncio.Event()
        hold = asyncio.Event()

        async def underlying(scope, receive, send):
            if scope["path"] in {"/slow", "/ws/page-updates"}:
                entered.set()
                await hold.wait()
            await send({"type": "http.response.start", "status": 200})

        middleware = RuntimeAdmissionMiddleware(underlying, admission=admission)

        async def request(path, kind="http"):
            messages = []
            async def send(message):
                messages.append(message)
            await middleware({"type": kind, "path": path, "method": "GET"}, None, send)
            return messages

        active = asyncio.create_task(request("/slow"))
        await entered.wait()
        rejected = await request("/another")
        assert rejected[0]["status"] == 503
        assert (b"retry-after", b"1") in rejected[0]["headers"]
        assert (await request("/health/live"))[0]["status"] == 200
        assert (await request("/health/ready"))[0]["status"] == 200
        assert (await request("/ws/dashboard", "websocket"))[0]["status"] == 200
        entered.clear()
        ws = asyncio.create_task(request("/ws/page-updates", "websocket"))
        await entered.wait()
        assert (await request("/ws/page-updates", "websocket"))[0]["code"] == 1013
        active.cancel()
        with pytest.raises(asyncio.CancelledError):
            await active
        assert (await request("/another"))[0]["status"] == 200
        hold.set()
        await ws
        stats = admission.snapshot()
        assert all(group["active"] == 0 for group in stats.values())
        assert stats["http"]["rejected"] == stats["page_ws"]["rejected"] == 1
    asyncio.run(scenario())


async def _until(predicate, timeout=2):
    end = monotonic() + timeout
    while monotonic() < end:
        if predicate():
            return
        await asyncio.sleep(.01)
    assert predicate()


def test_timed_out_and_cancelled_reads_do_not_multiply_workers():
    async def scenario():
        blocked = Event()
        reader = BoundedReadExecutor("blocked", 1)
        independent = BoundedReadExecutor("health", 1)
        context = ContextVar("correlation")
        context.set("request")
        try:
            with pytest.raises(ReadExecutorTimeout):
                await reader.run(blocked.wait, timeout=.03)
            assert reader.snapshot()["active"] == 1
            for _ in range(20):
                with pytest.raises(ReadExecutorBusy):
                    await reader.run(lambda: True, timeout=.1)
            assert await independent.run(context.get, timeout=.2) == "request"
            blocked.set()
            await _until(lambda: reader.snapshot()["active"] == 0)
            blocked.clear()
            task = asyncio.create_task(reader.run(blocked.wait, timeout=4))
            await _until(lambda: reader.snapshot()["active"] == 1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert reader.snapshot()["active"] == 1
            with pytest.raises(ReadExecutorBusy):
                await reader.run(lambda: True, timeout=.1)
        finally:
            blocked.set()
            await _until(lambda: reader.snapshot()["active"] == 0)
        assert reader.snapshot()["peak"] == 1
        assert await reader.run(lambda: 42, timeout=.2) == 42
    asyncio.run(scenario())


def test_recovery_independent_of_saturated_anyio_pool_and_repeated_cancel():
    async def scenario():
        limiter = anyio.to_thread.current_default_thread_limiter()
        limiter.total_tokens = 1
        api_started, release_api, owned_started, release_owned = Event(), Event(), Event(), Event()

        def occupy():
            api_started.set()
            release_api.wait()

        def mutation():
            owned_started.set()
            release_owned.wait()
            return True

        api_task = asyncio.create_task(anyio.to_thread.run_sync(occupy))
        owned = None
        try:
            await _until(api_started.is_set)
            owned = asyncio.create_task(run_owned_blocking(mutation))
            await _until(owned_started.is_set)
            for _ in range(3):
                owned.cancel()
                await asyncio.sleep(.02)
                assert not owned.done()
            release_owned.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(owned, 1)
            assert not api_task.done()
        finally:
            release_api.set()
            release_owned.set()
            await api_task
            if owned is not None:
                await asyncio.gather(owned, return_exceptions=True)
    asyncio.run(scenario())


def test_page_browser_command_and_frame_limits(monkeypatch):
    from app.scanner import page_push_websocket as page
    now = [100.]
    monkeypatch.setattr(page, "monotonic", lambda: now[0])
    budget = page._CommandBudget()
    assert all(budget.accept("{}") for _ in range(8))
    assert not budget.accept("{}")
    now[0] += .5
    assert budget.accept("{}")
    assert not budget.accept("😀" * page.MAX_COMMAND_BYTES)
    assert not budget.accept("\ud800")
    monkeypatch.setattr(page, "MAX_FRAME_BYTES", 32)
    with pytest.raises(page._BrowserOverload):
        page._encode_page_frame({"data": "x"*100})
    class Socket:
        async def send_text(self, text):
            await asyncio.Future()
    monkeypatch.setattr(page, "SEND_TIMEOUT_SECONDS", .02)
    with pytest.raises(TimeoutError):
        asyncio.run(page._send_page_json(Socket(), {"data": "x"}))


def test_generic_live_hub_retains_slot_across_reconnect():
    from app.scanner.vptx_live_stream import LiveHub
    async def scenario():
        release = Event()
        calls = []
        def read():
            calls.append(1)
            release.wait()
            return {"scanner_active": True}
        hub = LiveHub(read, lambda: {"scanner_active": False})
        first = hub.subscribe()
        try:
            frame = await asyncio.wait_for(first.get(), 2)
            assert frame[2] is False
            hub.unsubscribe(first)
            await _until(lambda: hub.task is None)
            second = hub.subscribe()
            assert (await asyncio.wait_for(second.get(), 2))[2] is False
            assert calls == [1] and hub.executor.snapshot()["active"] == 1
            hub.unsubscribe(second)
            await _until(lambda: hub.task is None)
        finally:
            release.set()
            await _until(lambda: hub.executor.snapshot()["active"] == 0)
    asyncio.run(scenario())


def _hung_replay_child(address, started, notifications=None):
    watchdog = ServiceWatchdog({"NOTIFY_SOCKET": address, "WATCHDOG_USEC": "1000000"})
    if notifications is not None:
        # Test the real progress loop in restricted runners without AF_UNIX.
        watchdog._notify = lambda value: notifications.put(value) or True
    watchdog.ready()
    # Exercise the actual durable consumer's loop; simulate a hung storage /
    # materializer step rather than hanging the test's own event loop.
    consumer = object.__new__(ExternalDurableConsumer)
    calls = 0
    def consume_once(handler):
        nonlocal calls
        calls += 1
        if calls == 2:
            started.set()
            Event().wait()
        return 1
    consumer.consume_once = consume_once
    consumer.run_forever(lambda _: True, Event(), progress_callback=watchdog.pulse)


def test_spawned_worker_stops_progress_notifications_during_hang():
    ctx = multiprocessing.get_context("spawn")
    started, notifications = ctx.Event(), ctx.Queue()
    process = ctx.Process(target=_hung_replay_child, args=("/unused", started, notifications))
    process.start()
    try:
        assert notifications.get(timeout=10) == b"READY=1"
        assert notifications.get(timeout=3) == b"WATCHDOG=1"
        assert started.wait(3)
        with pytest.raises(Empty):
            notifications.get(timeout=1.1)
        assert process.is_alive()
    finally:
        process.kill()
        process.join(5)
        notifications.close()
        notifications.join_thread()
    assert not process.is_alive()


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="systemd Unix socket")
def test_independent_watchdog_not_fooled_by_hung_consumer(tmp_path):
    # pytest path may exceed Unix socket's 108-byte limit.
    import tempfile
    with tempfile.TemporaryDirectory(prefix="wd-") as root:
        address = root + "/notify"
        try:
            server = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        except PermissionError:
            pytest.skip("runner prohibits Unix-domain datagram sockets")
        with server:
            server.bind(address)
            server.settimeout(5)
            other = ServiceWatchdog({"NOTIFY_SOCKET": address, "WATCHDOG_USEC": "1000000",
                                     "WATCHDOG_PID": str(os.getpid()+1)})
            assert not other.pulse()
            ctx = multiprocessing.get_context("spawn")
            started = ctx.Event()
            process = ctx.Process(target=_hung_replay_child, args=(address, started))
            process.start()
            try:
                assert server.recv(1024) == b"READY=1"
                assert server.recv(1024) == b"WATCHDOG=1"
                assert started.wait(3)
                server.settimeout(1.1)
                with pytest.raises(socket.timeout):
                    server.recv(1024)
                assert process.is_alive()
            finally:
                process.kill()
                process.join(5)
            assert not process.is_alive()


def test_read_only_api_cache_and_fail_closed_mailbox(tmp_path):
    async def scenario():
        path = tmp_path / "feed.json"
        publisher = FeedProcessSnapshotPublisher(_DataOnlyProjection(), path)
        assert publisher.publish_once()
        app = api.create_app(path)
        cache = app.state.projection_cache
        try:
            async with app.router.lifespan_context(app):
                await _until(lambda: cache.latest() is not None)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                             base_url="http://local") as client:
                    before = cache.executor.snapshot()["accepted"]
                    responses = await asyncio.gather(*(client.get("/api/v1/market-data/external/latest") for _ in range(80)))
                    assert all(r.status_code == 200 for r in responses)
                    assert all(r.json()["live_orders"] == "OFF" for r in responses)
                    assert cache.executor.snapshot()["accepted"] <= before + 1
                    assert (await client.get("/health/ready")).status_code == 503
                    assert (await client.get("/health/live")).status_code == 200
                    path.write_bytes(b"corrupt")
                    await _until(lambda: cache.latest() is None)
                    assert (await client.get("/api/v1/market-data/external/latest")).status_code == 503
                    assert (await client.get("/health/live")).status_code == 200
                    assert publisher.publish_once()
                    await _until(lambda: cache.latest() is not None)
                    assert (await client.get("/api/v1/market-data/external/latest")).status_code == 200
        finally:
            publisher.stop()
    asyncio.run(scenario())


def test_projection_cache_rejects_regressions_and_expiry(monkeypatch, tmp_path):
    async def scenario():
        cache = api.ProjectionCache(tmp_path / "feed.json")
        now = monotonic_ns()
        frames = iter([api._Projection(b"{}", "owner", 2, now, now, True),
                       api._Projection(b"{}", "owner", 1, now, now, True),
                       api._Projection(b"{}", "owner", 3, 1, 1, True)])
        monkeypatch.setattr(cache._reader, "read", lambda: next(frames))
        await cache.refresh()
        assert cache.latest() is not None
        await cache.refresh()
        assert cache.current is None
        await cache.refresh()
        assert cache.latest() is None
    asyncio.run(scenario())


def test_projection_cpu_budget_bounds_api_wait_and_preserves_health(tmp_path, monkeypatch):
    async def scenario():
        path = tmp_path / "feed.json"
        publisher = FeedProcessSnapshotPublisher(_DataOnlyProjection(), path)
        assert publisher.publish_once()
        app = api.create_app(path, cpu_budget_fraction=.25)
        cache = app.state.projection_cache
        pacing = app.state.projection_cpu_budget
        waiting = asyncio.Event()
        original_delay = pacing.budget.delay_seconds
        def blocked():
            waiting.set()
            return .1
        monkeypatch.setattr(pacing, "WAIT_LIMIT_SECONDS", .05)
        try:
            async with app.router.lifespan_context(app):
                await _until(lambda: cache.latest() is not None)
                monkeypatch.setattr(pacing.budget, "delay_seconds", blocked)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                             base_url="http://local") as client:
                    pending = asyncio.create_task(client.get("/api/v1/market-data/external/latest"))
                    await asyncio.wait_for(waiting.wait(), 1)
                    health = await asyncio.wait_for(client.get("/health/live"), .2)
                    assert health.status_code == 200
                    assert (await pending).json()["status"] == "CPU_BUDGET_WAIT"
                    assert pacing.snapshot()["wait_timeouts"] == 1
                    monkeypatch.setattr(pacing.budget, "delay_seconds", lambda: 0.)
                    responses = await asyncio.gather(*(client.get("/api/v1/market-data/external/latest") for _ in range(8)))
                    assert all(r.status_code == 200 and r.json()["live_orders"] == "OFF" for r in responses)
                    monkeypatch.setattr(pacing.budget, "delay_seconds", original_delay)
                    assert (await client.get("/health/ready")).json()["cpu_budget"]["fraction_of_one_core"] == .25
        finally:
            publisher.stop()
    asyncio.run(scenario())


def test_projection_cpu_budget_rejects_unsafe_configuration(tmp_path, monkeypatch):
    monkeypatch.setenv("SHARED_INDEX_PROJECTION_CPU_FRACTION", "nan")
    with pytest.raises(ValueError):
        api.create_app(tmp_path / "feed.json")
    monkeypatch.setenv("SHARED_INDEX_PROJECTION_CPU_FRACTION", "0.25")
    app = api.create_app(tmp_path / "feed.json")
    assert app.state.projection_cpu_budget.budget.fraction == .25


def test_projection_adaptive_cpu_budget_is_opt_in_and_bounded(tmp_path, monkeypatch):
    monkeypatch.delenv("SHARED_INDEX_PROJECTION_CPU_FRACTION", raising=False)
    monkeypatch.setenv("SHARED_INDEX_PROJECTION_CPU_MIN_FRACTION", "0.10")
    with pytest.raises(ValueError, match="configured maximum"):
        api.create_app(tmp_path / "feed.json")
    app = api.create_app(tmp_path / "feed.json", cpu_budget_fraction=.25)
    budget = app.state.projection_cpu_budget.budget
    assert budget.fraction == .10
    assert budget.snapshot()["max_fraction_of_one_core"] == .25
    monkeypatch.setenv("SHARED_INDEX_PROJECTION_CPU_MIN_FRACTION", "0.30")
    with pytest.raises(ValueError, match="adaptive minimum"):
        api.create_app(tmp_path / "feed.json", cpu_budget_fraction=.25)


def test_projection_idle_refresh_is_budgeted_and_retry_preserves_health(tmp_path, monkeypatch):
    async def scenario():
        path = tmp_path / "feed.json"
        publisher = FeedProcessSnapshotPublisher(_DataOnlyProjection(), path)
        assert publisher.publish_once()
        app = api.create_app(path, cpu_budget_fraction=.25)
        pacing = app.state.projection_cpu_budget
        cache = app.state.projection_cache
        monkeypatch.setattr(pacing, "WAIT_LIMIT_SECONDS", .04)
        monkeypatch.setattr(pacing.budget, "delay_seconds", lambda: .1)
        try:
            async with app.router.lifespan_context(app):
                # No HTTP traffic at all: the refresh still consults the gate.
                await _until(lambda: pacing.refresh_deferrals >= 1)
                assert cache.samples == 0 and cache.current is None
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                             base_url="http://local") as client:
                    assert (await client.get("/health/live")).status_code == 200
                monkeypatch.setattr(pacing.budget, "delay_seconds", lambda: 0.)
                await _until(lambda: cache.samples > 0)
                assert cache.latest() is not None
        finally:
            publisher.stop()
    asyncio.run(scenario())


def test_refresh_priority_does_not_strand_request_waiters(monkeypatch):
    async def scenario():
        pacing = api.ProjectionCPUPacing(.25)
        monkeypatch.setattr(pacing.budget, "delay_seconds", lambda: 0.)
        pacing.begin_refresh()
        request = asyncio.create_task(pacing.acquire())
        await _until(lambda: pacing.waiters == 1)
        assert not request.done()
        # The refresh can proceed while the HTTP request holds its wait lock.
        assert await asyncio.wait_for(pacing.acquire(refresh=True), .1)
        pacing.end_refresh()
        assert await request is True
        assert pacing.waiters == 0
        pacing.begin_refresh()
        request = asyncio.create_task(pacing.acquire())
        await _until(lambda: pacing.waiters == 1)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        assert pacing.waiters == 0
        pacing.end_refresh()
        assert await pacing.acquire()
    asyncio.run(scenario())


def test_projection_shared_allocation_lease_released_on_shutdown(tmp_path, monkeypatch):
    import json
    from app.core.shared_cpu_budget import AllocationPolicy, SharedCPUClient

    directory = tmp_path / "allocation"
    directory.mkdir()
    path = tmp_path / "policy.json"
    path.write_text(json.dumps({"total_bps": 2000, "workers": {
        "api": {"floor_bps": 1000, "ceiling_bps": 2000, "weight": 1}}}))
    monkeypatch.setenv("SHARED_INDEX_CPU_ALLOCATION_DIRECTORY", str(directory))
    monkeypatch.setenv("SHARED_INDEX_CPU_ALLOCATION_POLICY", str(path))
    monkeypatch.setenv("SHARED_INDEX_CPU_ALLOCATION_SLOT", "api")
    monkeypatch.delenv("SHARED_INDEX_PROJECTION_CPU_FRACTION", raising=False)
    monkeypatch.delenv("SHARED_INDEX_PROJECTION_CPU_MIN_FRACTION", raising=False)
    policy = AllocationPolicy.load(path)

    async def scenario():
        app = api.create_app(tmp_path / "feed.json")
        async with app.router.lifespan_context(app):
            budget = app.state.projection_cpu_budget.budget.snapshot()
            assert budget["shared_allocation"] and budget["fraction_of_one_core"] == .10
            with pytest.raises(OSError):
                SharedCPUClient(directory, policy, "api")
        with SharedCPUClient(directory, policy, "api"):
            pass
    asyncio.run(scenario())
    monkeypatch.setenv("SHARED_INDEX_PROJECTION_CPU_FRACTION", ".25")
    with pytest.raises(ValueError, match="does not match"):
        api.create_app(tmp_path / "feed.json")


def test_projection_reader_reuses_only_identical_bytes_and_rechecks_owner(tmp_path, monkeypatch):
    path = tmp_path / "feed.json"
    publisher = FeedProcessSnapshotPublisher(_DataOnlyProjection(), path)
    reader = api._ProjectionReader(path)
    original_build = api._build_projection
    original_validate = api._validate_owner_liveness
    builds, validations = [], []

    def build(*args, **kwargs):
        builds.append(True)
        return original_build(*args, **kwargs)

    def validate(*args, **kwargs):
        validations.append(True)
        return original_validate(*args, **kwargs)

    monkeypatch.setattr(api, "_build_projection", build)
    monkeypatch.setattr(api, "_validate_owner_liveness", validate)
    try:
        assert publisher.publish_once()
        first = reader.read()
        second = reader.read()
        assert second.body is first.body
        assert second.sampled_ns >= first.sampled_ns
        assert second.capture_ns == first.capture_ns
        assert builds == [True] and validations == [True]

        def dead_owner(*args, **kwargs):
            raise ValueError("owner no longer live")
        monkeypatch.setattr(api, "_validate_owner_liveness", dead_owner)
        with pytest.raises(api.FeedSnapshotUnavailable):
            reader.read()
        assert reader.cached is None

        monkeypatch.setattr(api, "_validate_owner_liveness", validate)
        assert publisher.publish_once()
        third = reader.read()
        assert third.publication_sequence > first.publication_sequence
        assert len(builds) == 2
        path.write_bytes(b"corrupt")
        with pytest.raises(api.FeedSnapshotUnavailable):
            reader.read()
        assert reader.cached is None
    finally:
        publisher.stop()
