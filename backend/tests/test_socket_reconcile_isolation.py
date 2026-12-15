"""A failed shard must not abort eligible sibling reconciliation."""
import pytest

import app.market_data.common_websocket as common
from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup
from app.market_data.registry import InstrumentRegistry
from app.market_data.tests.test_common_websocket import FakeSocket, descriptor


@pytest.fixture
def unpaced_broker(monkeypatch):
    monkeypatch.setattr(common, "_SHARED_BROKER_MIN_CONNECT_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(common, "_SHARED_BROKER_LAST_CONNECT_STARTED_AT", 0.0)
    monkeypatch.setattr(common, "_SHARED_BROKER_COOLDOWN_UNTIL", 0.0)


def test_factory_failure_does_not_prevent_later_shards(monkeypatch, unpaced_broker):
    registry = InstrumentRegistry()
    items = [descriptor(str(n)) for n in (101, 102, 103)]
    registry.register_many(items)
    attempts = []

    def factory():
        attempts.append(None)
        if len(attempts) == 1:
            raise RuntimeError("first shard factory failed")
        return FakeSocket()

    manager = CommonWebSocketManager(registry, socket_factory=factory)
    manager._max_tokens_per_socket = 1
    monkeypatch.setattr(manager, "_ensure_recovery_supervisor", lambda: None)
    try:
        with pytest.raises(RuntimeError, match="first shard factory failed"):
            manager.subscribe("cash", [item.key for item in items])
        assert len(attempts) == 3
        assert manager.snapshot()["connected_groups"] == ["1:1", "1:2"]
        assert manager.snapshot()["missing_socket_groups"] == ["1:0"]
        assert len(registry.subscriptions()) == 3
        assert SocketGroup(1, 0) not in manager._socket_generation
        manager.recover_disconnected(min_age_seconds=0, silent_age_seconds=-1)
        assert sorted(manager.snapshot()["connected_groups"]) == ["1:0", "1:1", "1:2"]
        assert len(attempts) == 4
    finally:
        manager.close()


@pytest.mark.parametrize("operation", ["subscribe", "unsubscribe"])
def test_subscription_failure_preserves_healthy_sibling_progress(
    monkeypatch, unpaced_broker, operation
):
    registry = InstrumentRegistry()
    a, delta_a, b, delta_b, c = [
        descriptor(str(n)) for n in (101, 102, 201, 202, 301)
    ]
    registry.register_many([a, delta_a, b, delta_b, c])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    monkeypatch.setattr(manager, "_ensure_recovery_supervisor", lambda: None)
    ga, gb, gc = (SocketGroup(mode, 0) for mode in (1, 2, 3))

    def fail(*args, **kwargs):
        raise RuntimeError(f"first shard {operation} failed")

    try:
        manager.subscribe("a", [a.key] + ([delta_a.key] if operation == "unsubscribe" else []), mode=1)
        manager.subscribe("b", [b.key], mode=2)
        old_a, old_b = manager._sockets[ga], manager._sockets[gb]
        generation_b = manager._socket_generation[gb]
        method = "subscribe_groups" if operation == "subscribe" else "unsubscribe_groups"
        monkeypatch.setattr(old_a, method, fail)
        # Batch independent desired deltas into one serialized reconcile pass.
        with manager._reconcile_lock:
            if operation == "subscribe":
                registry.subscribe("a", delta_a.key, mode=1)
            else:
                registry.unsubscribe("a", delta_a.key)
            registry.subscribe("b", delta_b.key, mode=2)
            registry.subscribe("c", c.key, mode=3)
            with pytest.raises(RuntimeError, match=f"first shard {operation} failed"):
                manager._reconcile()
            with manager._lock:
                assert ga not in manager._sockets
                assert ga not in manager._socket_tokens
                assert manager._sockets[gb] is old_b
                assert manager._socket_generation[gb] == generation_b
                assert manager._socket_tokens[gb] == {(1, "201"), (1, "202")}
                assert manager._sockets[gc].connected
                assert manager._socket_tokens[gc] == {(1, "301")}
            assert old_b.subscribe_calls == [({1: ["202"]}, 2)]
            assert not old_b.closed
            assert registry.snapshot_consumer("a") == (
                {a.key: 1, delta_a.key: 1} if operation == "subscribe" else {a.key: 1}
            )
    finally:
        manager.close()
