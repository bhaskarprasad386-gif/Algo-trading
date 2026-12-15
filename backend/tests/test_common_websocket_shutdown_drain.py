from __future__ import annotations

import time

from app.market_data.common_websocket import CommonWebSocketManager


def test_shutdown_drain_waits_for_near_boundary_retirement_to_finish(monkeypatch):
    manager = CommonWebSocketManager()
    snapshots = iter([
        {"retired_transport_count": 1},
        {"retired_transport_count": 1},
        {"retired_transport_count": 0},
        {"retired_transport_count": 0},
    ])
    retries = {"close": 0, "watch": 0}

    monkeypatch.setattr(manager, "snapshot", lambda: next(snapshots))
    monkeypatch.setattr(
        manager,
        "_retry_pending_retired_transport_closes",
        lambda **_kwargs: retries.__setitem__("close", retries["close"] + 1),
    )
    monkeypatch.setattr(
        manager,
        "_retry_pending_retired_transport_watchers",
        lambda: retries.__setitem__("watch", retries["watch"] + 1),
    )

    assert manager._drain_shutdown_retirements(time.monotonic() + 1.0) is True
    assert retries == {"close": 3, "watch": 3}


def test_shutdown_drain_times_out_without_releasing_retirement_fence(monkeypatch):
    manager = CommonWebSocketManager()
    monkeypatch.setattr(
        manager,
        "snapshot",
        lambda: {"retired_transport_count": 1},
    )
    monkeypatch.setattr(manager, "_retry_pending_retired_transport_closes", lambda **_kwargs: None)
    monkeypatch.setattr(manager, "_retry_pending_retired_transport_watchers", lambda: None)

    assert manager._drain_shutdown_retirements(time.monotonic() + 0.02) is False
    assert manager.snapshot()["retired_transport_count"] == 1


def test_retired_transport_snapshot_includes_transport_identity(monkeypatch):
    from threading import Event, Thread
    from app.market_data.common_websocket import SocketGroup

    manager = CommonWebSocketManager()
    release = Event()
    transport = Thread(target=release.wait, name="test-angel-transport", daemon=True)
    transport.start()

    class Socket:
        _transport_thread = transport

    monkeypatch.setattr(manager, "_start_retired_transport_close", lambda _key, _record: True)
    manager._close_socket_tracked(
        Socket(), group=SocketGroup(mode=3, shard=1), generation=7,
        reason="test_retirement", timeout=0.1,
    )
    retired = manager.snapshot()["retired_transports"][0]
    assert retired["group"] == "3:1"
    assert retired["generation"] == 7
    assert retired["transport_thread_name"] == "test-angel-transport"
    assert retired["transport_thread_ident"] == transport.ident
    assert retired["transport_thread_alive_at_retirement"] is True

    release.set()
    transport.join(timeout=1.0)


def test_shutdown_drain_waits_for_three_inflight_callback_retirements(monkeypatch):
    from threading import Event, Thread
    from app.market_data.common_websocket import SocketGroup

    manager = CommonWebSocketManager()
    manager._closed = True
    release = Event()
    entered = [Event() for _ in range(3)]

    class Adapter:
        def __init__(self, index):
            self.index = index

        def stop(self, *, timeout, drain):
            entered[self.index].set()
            assert release.wait(timeout=3.0)

    for index in range(3):
        manager._schedule_callback_adapter_retirement(Adapter(index), SocketGroup(3, index), 1)
    try:
        assert all(event.wait(timeout=1.0) for event in entered)
        assert manager.snapshot()["callback_retirement_inflight_count"] == 3
        assert manager.snapshot()["retired_transport_count"] == 0
        observed = Event()
        snapshot = manager.snapshot

        def observe():
            state = snapshot()
            if state["callback_retirement_inflight_count"]:
                observed.set()
            return state

        monkeypatch.setattr(manager, "snapshot", observe)
        result = []
        drain = Thread(target=lambda: result.append(
            manager._drain_shutdown_retirements(time.monotonic() + 2.0)
        ), daemon=True)
        drain.start()
        assert observed.wait(timeout=1.0)
        assert drain.is_alive()
        release.set()
        drain.join(timeout=2.0)
        assert result == [True]
        assert snapshot()["callback_retirement_inflight_count"] == 0
    finally:
        release.set()
        manager.close()


def test_callback_drain_deadline_keeps_every_unresolved_field_visible(monkeypatch):
    manager = CommonWebSocketManager()
    for field in (
        "retired_callback_worker_count",
        "callback_retirement_start_pending_count",
        "callback_retirement_inflight_count",
        "callback_retirement_watch_pending_count",
    ):
        monkeypatch.setattr(manager, "snapshot", lambda field=field: {field: 1})
        assert manager._drain_shutdown_retirements(time.monotonic() + 0.02) is False
        assert manager.snapshot()[field] == 1


def test_shutdown_drain_retries_pending_callback_stop(monkeypatch):
    manager = CommonWebSocketManager()
    manager._closed = True
    from app.market_data.common_websocket import SocketGroup

    class Adapter:
        def stop(self, *, timeout, drain):
            return None

    group = SocketGroup(3, 0)
    key = manager._callback_retirement_key(group, 1)
    manager._callback_retirement_start_pending[key] = {
        "adapter": Adapter(), "group": group, "generation": 1, "starting": False,
    }
    assert manager._drain_shutdown_retirements(time.monotonic() + 1.0) is True
    state = manager.snapshot()
    assert state["callback_retirement_start_pending_count"] == 0
    assert state["callback_retirement_inflight_count"] == 0
    manager.close()
