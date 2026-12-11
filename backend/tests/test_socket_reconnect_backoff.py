import time

from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup
from app.market_data.common_strategy_feed import SharedIndexOnlyWebSocketManager
from app.market_data.socket_reconnect_backoff import SocketReconnectBackoff
from app.market_data.registry import InstrumentRegistry
from app.market_data.tests.test_common_websocket import FakeSocket, descriptor
import app.market_data.common_websocket as common


def test_backoff_is_independent_bounded_and_generation_deduplicated():
    p = SocketReconnectBackoff(True)
    a, b = SocketGroup(3, 1), SocketGroup(3, 2)
    p.failed(a, 1, 0, "disconnect")
    assert not p.blocked(a, 0)
    for gen, delay in enumerate((5, 10, 20, 40, 60, 60), 2):
        p.failed(a, gen, 100 * gen, "connect")
        p.failed(a, gen, 100 * gen + 1, "duplicate")
        p.failed(a, gen - 1, 100 * gen + 1, "old")
        assert p.remaining(a, 100 * gen) == delay
        assert p.blocked(a, 100 * gen)
        assert not p.blocked(b, 100 * gen)
    assert p.snapshot(700)["deferred_admissions"] == 6
    p.retain({b})
    assert not p.groups


def test_stable_delivery_not_handshake_or_single_tick_resets_streak():
    p = SocketReconnectBackoff(True)
    g = SocketGroup(3, 2)
    p.failed(g, 1, 0, "disconnect")
    p.failed(g, 2, 1, "disconnect")
    p.delivered(g, 2, 20)  # stale generation
    assert p.groups[g].stable_since is None
    p.delivered(g, 3, 20)
    p.delivered(g, 3, 40)  # too sparse to prove stable delivery
    assert p.groups[g].stable_since == 40
    for stamp in (50, 60, 70):
        p.delivered(g, 3, stamp)
    assert g not in p.groups
    assert p.resets == 1
    p.failed(g, 3, 71, "disconnect")
    assert p.remaining(g, 71) == 0


def test_production_policy_enabled_only_for_shared_index_owner():
    assert SharedIndexOnlyWebSocketManager.RECONNECT_BACKOFF_ENABLED is True
    assert CommonWebSocketManager.RECONNECT_BACKOFF_ENABLED is False


class PacedManager(CommonWebSocketManager):
    RECONNECT_BACKOFF_ENABLED = True


def test_repeated_stale_recovery_defers_only_failed_group(monkeypatch):
    monkeypatch.setattr(common, "_SHARED_BROKER_MIN_CONNECT_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(common, "_SHARED_BROKER_COOLDOWN_UNTIL", 0.0)
    monkeypatch.setattr(common, "_SHARED_BROKER_LAST_CONNECT_STARTED_AT", 0.0)
    reg = InstrumentRegistry()
    items = [descriptor("101"), descriptor("102"), descriptor("103")]
    reg.register_many(items)
    manager = PacedManager(reg, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    # Exercise deterministic manual supervisor passes, no periodic race.
    monkeypatch.setattr(manager, "_ensure_recovery_supervisor", lambda: None)
    a, b, c = (SocketGroup(1, n) for n in range(3))

    def disconnect(group):
        with manager._lock:
            socket = manager._sockets[group]
            socket.connected = False
            manager._socket_created_at[group] -= 2
        return socket

    def recover():
        return manager.recover_disconnected(min_age_seconds=0, silent_age_seconds=-1)

    def wait_for_group(group):
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            with manager._lock:
                socket = manager._sockets.get(group)
                if socket is not None and socket.connected:
                    return socket
            time.sleep(.01)
        raise AssertionError("replacement did not connect")

    try:
        manager.subscribe("cash", [item.key for item in items])
        with manager._reconcile_lock:
            original_a = disconnect(a)
            healthy_b = manager._sockets[b]
            healthy_c = manager._sockets[c]
            assert recover() == 1
        new_a = wait_for_group(a)
        assert new_a is not original_a and original_a.closed
        # A retirement-completion callback may reconcile independently of
        # the periodic supervisor. Serialize the injected disconnect and
        # explicit sweep against that legitimate competing recovery path.
        with manager._reconcile_lock:
            disconnect(a)
            assert recover() == 1
        with manager._lock:
            assert a not in manager._sockets
            assert manager._group_reconnect.remaining(a, time.monotonic()) > 0
        before = manager.snapshot()["recovery_attempts"]
        for _ in range(3):
            assert recover() == 0
        assert manager.snapshot()["recovery_attempts"] == before
        # An unrelated failed group still gets its immediate first recovery.
        with manager._reconcile_lock:
            disconnect(c)
            assert recover() == 1
        assert wait_for_group(c) is not healthy_c
        assert manager._sockets[b] is healthy_b and not healthy_b.closed
        with manager._lock:
            assert a not in manager._sockets
            manager._group_reconnect.groups[a].deadline = time.monotonic() - 1
        recover()
        assert wait_for_group(a) is not new_a
        assert manager._sockets[b] is healthy_b
        assert manager.snapshot()["socket_reconnect_backoff"]["enabled"]
    finally:
        manager.close()


def test_global_broker_cooldown_does_not_allocate_aging_placeholder(monkeypatch):
    monkeypatch.setattr(common, "_SHARED_BROKER_MIN_CONNECT_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(common, "_SHARED_BROKER_LAST_CONNECT_STARTED_AT", 0.0)
    monkeypatch.setattr(common, "_SHARED_BROKER_COOLDOWN_UNTIL", time.monotonic() + 60)
    reg = InstrumentRegistry()
    item = descriptor("104")
    reg.register(item)
    manager = PacedManager(reg, socket_factory=FakeSocket)
    monkeypatch.setattr(manager, "_ensure_recovery_supervisor", lambda: None)
    try:
        manager.subscribe("cash", [item.key])
        assert not manager._sockets
        assert not manager._connect_pending_generation
        assert reg.subscriptions()
        assert manager.recover_disconnected(min_age_seconds=0, silent_age_seconds=-1) == 0
        monkeypatch.setattr(common, "_SHARED_BROKER_COOLDOWN_UNTIL", 0.0)
        manager.recover_disconnected(min_age_seconds=0, silent_age_seconds=-1)
        assert manager.snapshot()["connected_groups"] == ["1:0"]
    finally:
        manager.close()
