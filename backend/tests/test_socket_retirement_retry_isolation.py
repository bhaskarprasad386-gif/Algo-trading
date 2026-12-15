"""Retained close retries must not block the shared recovery supervisor."""
from threading import Event, Thread

import pytest

from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup
from app.market_data.tests.test_common_websocket import FakeSocket


@pytest.mark.parametrize("during_shutdown", [False, True])
def test_retained_close_retry_starts_without_waiting_and_preserves_fence(
    monkeypatch, during_shutdown
):
    close_entered = Event()
    release_close = Event()
    retry_done = Event()
    completion = Event()
    errors = []

    class BlockingCloseSocket(FakeSocket):
        def close(self):
            close_entered.set()
            release_close.wait(timeout=8.0)
            super().close()

    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    socket = BlockingCloseSocket()
    group = SocketGroup(1, 0)
    original = manager._close_socket_bounded

    def spawn_failure(*args, **kwargs):
        raise RuntimeError("simulated close worker spawn failure")

    def retry():
        try:
            manager._retry_pending_retired_transport_closes(allow_closed=during_shutdown)
        except Exception as exc:
            errors.append(exc)
        finally:
            retry_done.set()

    thread = Thread(target=retry, daemon=True)
    try:
        monkeypatch.setattr(manager, "_close_socket_bounded", spawn_failure)
        manager._close_socket_tracked(
            socket, group=group, generation=12, reason="test_retry",
            on_finished=completion.set, timeout=5.0,
        )
        with manager._lock:
            key, initial = next(iter(manager._retired_transports.items()))
            initial = dict(initial)
            assert initial["close_start_pending"] is True
            assert manager._has_retired_transport_for_group_locked(group)
            if during_shutdown:
                manager._closed = True

        monkeypatch.setattr(manager, "_close_socket_bounded", original)
        thread.start()
        assert close_entered.wait(timeout=2.0)
        # The close deliberately remains blocked. The old retry path waited
        # five seconds; the revised path only launches the retained worker.
        assert retry_done.wait(timeout=2.0)
        assert not errors
        assert not completion.is_set()

        with manager._lock:
            assert not manager._retired_transport_close_pending
            record = manager._retired_transports[key]
            assert manager._has_retired_transport_for_group_locked(group)
            assert record["close_worker_alive"] is True
            assert record["close_start_pending"] is False
            for field in (
                "retired_at", "retired_at_monotonic", "generation", "reason",
                "transport_thread_name", "transport_thread_ident",
                "transport_thread_alive_at_retirement",
            ):
                assert record[field] == initial[field]

        release_close.set()
        assert completion.wait(timeout=2.0)
        assert socket.closed
        with manager._lock:
            assert not manager._retired_transports
            assert not manager._has_retired_transport_for_group_locked(group)
    finally:
        release_close.set()
        if thread.ident is not None:
            thread.join(timeout=6.0)
        monkeypatch.setattr(manager, "_close_socket_bounded", original)
        manager.close()
