"""Cross-PR recovery handoff regression coverage for the combined backend."""
import time

from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup
from app.market_data.tests.test_common_websocket import FakeSocket


class PacedManager(CommonWebSocketManager):
    RECONNECT_BACKOFF_ENABLED = True


def test_late_operation_recovery_waits_for_local_cooldown_without_blocking_sibling(monkeypatch):
    manager = PacedManager(socket_factory=FakeSocket)
    monkeypatch.setattr(manager, "_broker_cooldown_remaining", lambda: 0.0)
    a, b = SocketGroup(3, 0), SocketGroup(3, 1)
    try:
        with manager._lock:
            now = time.monotonic()
            manager._group_reconnect.failed(a, 1, now, "first")
            manager._group_reconnect.failed(a, 2, now, "second")
            manager._queue_late_operation_reconcile_locked(a, 10)
            manager._queue_late_operation_reconcile_locked(b, 11)
            assert manager._ready_late_operation_reconciles_locked() == {b: 11}
            assert manager._late_operation_reconcile_pending == {a: 10, b: 11}
            manager._group_reconnect.groups[a].deadline = now - 1
            assert manager._ready_late_operation_reconciles_locked() == {a: 10, b: 11}
    finally:
        manager.close()


def test_recovery_readiness_fences_active_sdk_operation_and_preserves_sibling(monkeypatch):
    manager = PacedManager(socket_factory=FakeSocket)
    monkeypatch.setattr(manager, "_broker_cooldown_remaining", lambda: 0.0)
    a, b = SocketGroup(3, 0), SocketGroup(3, 2)
    try:
        with manager._lock:
            manager._socket_operation_workers["op-test"] = {"group": "3:0"}
            manager._queue_late_operation_reconcile_locked(a, 1)
            manager._queue_late_operation_reconcile_locked(b, 2)
            assert manager._recovery_group_fenced_locked(a, time.monotonic())
            assert not manager._recovery_group_fenced_locked(b, time.monotonic())
            assert manager._ready_late_operation_reconciles_locked() == {b: 2}
            manager._socket_operation_workers.pop("op-test")
            assert manager._ready_late_operation_reconciles_locked() == {a: 1, b: 2}
    finally:
        with manager._lock:
            manager._socket_operation_workers.pop("op-test", None)
        manager.close()
