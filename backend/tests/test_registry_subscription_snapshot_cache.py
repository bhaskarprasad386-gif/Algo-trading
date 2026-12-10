"""Immutable registry snapshots are reused only while subscriptions are unchanged."""
from dataclasses import FrozenInstanceError

import pytest

from app.market_data.registry import InstrumentRegistry
from app.market_data.tests.test_common_websocket import descriptor


def test_stable_snapshot_reuses_records_and_preserves_order(monkeypatch):
    registry = InstrumentRegistry()
    items = [descriptor(str(n)) for n in range(100, 148)]
    registry.register_many(reversed(items))
    for item in reversed(items):
        registry.subscribe("owner", item.key, mode=3)

    calls = []
    original = registry._subscription_locked

    def counted(key):
        calls.append(key)
        return original(key)

    monkeypatch.setattr(registry, "_subscription_locked", counted)
    snapshot = registry.subscriptions()
    assert [sub.key for sub in snapshot] == [item.key for item in items]
    assert len(calls) == 48
    for _ in range(100):
        assert registry.subscriptions() is snapshot
    assert len(calls) == 48
    with pytest.raises(FrozenInstanceError):
        snapshot[0].mode = 1
    assert isinstance(snapshot[0].consumers, frozenset)


def test_snapshot_invalidates_for_every_consumer_mutation_and_rollback():
    registry = InstrumentRegistry()
    a, b = descriptor("101"), descriptor("102")
    registry.register_many([a, b])
    empty = registry.subscriptions()
    assert empty == ()
    registry.subscribe("owner", a.key, mode=1)
    first = registry.subscriptions()
    assert first[0].mode == 1

    registry.subscribe("owner", a.key, mode=1)
    registry.unsubscribe("absent", a.key)
    assert registry.clear_consumer("absent") == 0
    assert registry.subscriptions() is first

    registry.subscribe("owner", a.key, mode=3)
    changed = registry.subscriptions()
    assert changed[0].mode == 3
    assert first[0].mode == 1

    registry.subscribe("peer", a.key, mode=2)
    shared = registry.subscriptions()
    assert shared[0].consumers == frozenset({"owner", "peer"})
    assert shared[0].mode == 3

    registry.restore_consumer("owner", {b.key: 4})
    restored = registry.subscriptions()
    assert [(s.key, s.mode, s.consumers) for s in restored] == [
        (a.key, 2, frozenset({"peer"})),
        (b.key, 4, frozenset({"owner"})),
    ]
    assert shared[0].consumers == frozenset({"owner", "peer"})

    registry.unsubscribe("peer", a.key)
    assert [s.key for s in registry.subscriptions()] == [b.key]
    assert registry.clear_consumer("owner") == 1
    assert registry.subscriptions() == ()
    assert restored[1].key == b.key


def test_failed_restore_and_descriptor_mutations_do_not_invalidate_active_view():
    registry = InstrumentRegistry()
    a, b, missing = (descriptor(str(n)) for n in (101, 102, 103))
    registry.register(a)
    registry.subscribe("owner", a.key)
    snapshot = registry.subscriptions()
    with pytest.raises(KeyError):
        registry.restore_consumer("owner", {missing.key: 3})
    assert registry.subscriptions() is snapshot
    registry.register_many([a, b])
    assert registry.unregister_many([a.key, b.key]) == 1
    assert registry.subscriptions() is snapshot
    assert registry.get(a.key) == a
    assert registry.get(b.key) is None
