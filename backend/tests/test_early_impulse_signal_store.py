from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
import pytest


def _signal(**kwargs):
    return {"underlying": "NIFTY", "direction": "BUY", "score": 85, "entry": 100, **kwargs}


def test_store_accepts_scanner_only_signal():
    store = EarlyImpulseSignalStore(max_signals=2, cooldown_seconds=10)
    assert store.publish(_signal(), now=100)
    s = store.snapshot(now=100)
    assert s["signal_count"] == 1 and s["signals"][0]["scanner_only"]
    assert s["signals"][0]["order_routing_enabled"] is False


def test_cooldown_suppresses_same_direction_duplicate():
    store = EarlyImpulseSignalStore(cooldown_seconds=20)
    assert store.publish(_signal(), now=100)
    assert not store.publish(_signal(score=90), now=110)
    assert store.snapshot(now=110)["suppressed_duplicate_count"] == 1
    assert store.publish(_signal(), now=121)


def test_opposite_direction_is_not_blocked():
    store = EarlyImpulseSignalStore(cooldown_seconds=60)
    assert store.publish(_signal(), now=10)
    assert store.publish(_signal(direction="SELL"), now=11)


def test_history_bounded():
    store = EarlyImpulseSignalStore(max_signals=2, cooldown_seconds=0)
    for i in range(3):
        assert store.publish(_signal(entry=100+i), now=i)
    assert [s["entry"] for s in store.snapshot(now=2)["signals"]] == [102, 101]


@pytest.mark.parametrize("bad", [
    {"underlying": "", "direction": "BUY", "score": 80},
    {"underlying": "NIFTY", "direction": "HOLD", "score": 80},
    {"underlying": "NIFTY", "direction": "BUY", "score": True},
    {"underlying": "NIFTY", "direction": "BUY", "score": 74},
])
def test_invalid_signal_rejected(bad):
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(bad, now=1)


def test_clear_resets_history_and_cooldowns():
    store = EarlyImpulseSignalStore()
    store.publish(_signal(), now=100)
    store.clear()
    assert store.snapshot()["signal_count"] == 0
    assert store.publish(_signal(), now=101)


def test_cooldown_rejects_clock_regression():
    store = EarlyImpulseSignalStore(cooldown_seconds=20)
    assert store.publish(_signal(), now=100)
    assert not store.publish(_signal(score=90), now=90)
    assert not store.publish(_signal(score=91), now=110)
    assert store.snapshot(now=121)["suppressed_duplicate_count"] == 2
    assert store.publish(_signal(), now=121)


@pytest.mark.parametrize("bad_timestamp", [float("nan"), float("inf"), float("-inf")])
def test_publish_rejects_non_finite_timestamp(bad_timestamp):
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(_signal(), now=bad_timestamp)


@pytest.mark.parametrize("bad_score", [float("nan"), float("inf"), float("-inf")])
def test_publish_rejects_non_finite_score(bad_score):
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(_signal(score=bad_score), now=1)


def test_new_feed_epoch_resets_cooldown_but_preserves_history():
    store = EarlyImpulseSignalStore(cooldown_seconds=30)
    assert store.begin_epoch(4)
    assert store.publish(_signal(feed_epoch=4), now=100)
    assert not store.publish(_signal(feed_epoch=4, score=90), now=110)
    assert store.begin_epoch(5)
    assert store.publish(_signal(feed_epoch=5, score=91), now=111)
    snapshot = store.snapshot(now=111)
    assert snapshot["feed_epoch"] == 5
    assert snapshot["signal_count"] == 2
    assert [signal["feed_epoch"] for signal in snapshot["signals"]] == [5, 4]


def test_stale_feed_epoch_signal_rejected_after_reconnect():
    store = EarlyImpulseSignalStore(cooldown_seconds=0)
    assert store.begin_epoch(9)
    assert store.publish(_signal(feed_epoch=9), now=100)
    assert store.begin_epoch(10)
    assert not store.publish(_signal(feed_epoch=9, score=90), now=101)
    assert store.publish(_signal(feed_epoch=10, score=91), now=102)
    snapshot = store.snapshot(now=102)
    assert snapshot["feed_epoch"] == 10
    assert snapshot["signals"][0]["feed_epoch"] == 10
    assert snapshot["suppressed_duplicate_count"] == 1


def test_signal_store_rejects_epoch_regression():
    store = EarlyImpulseSignalStore()
    assert store.begin_epoch(3)
    assert not store.begin_epoch(2)
    assert store.snapshot()["feed_epoch"] == 3


def test_epochless_signal_rejected_after_epoch_is_active():
    store = EarlyImpulseSignalStore(cooldown_seconds=0)
    assert store.begin_epoch(2)
    assert not store.publish(_signal(), now=1)
    assert store.publish(_signal(feed_epoch=2), now=2)
    assert store.snapshot(now=2)["suppressed_duplicate_count"] == 1



def test_signal_store_expires_old_signals_from_snapshot():
    store = EarlyImpulseSignalStore(signal_ttl_seconds=10)
    assert store.publish({"underlying": "NIFTY", "direction": "BUY", "score": 80}, now=100)
    assert store.snapshot(now=100)["signal_count"] == 1
    assert store.snapshot(now=111)["signal_count"] == 0
    assert store.publish({"underlying": "BANKNIFTY", "direction": "SELL", "score": 82}, now=111)
    signals = store.snapshot(now=111)["signals"]
    assert len(signals) <= 1
    assert signals[0]["underlying"] == "BANKNIFTY"


def test_signal_store_rejects_nonpositive_ttl():
    import pytest
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore(signal_ttl_seconds=0)


def _pair(expiry, suffix):
    return {
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": expiry, "expiry_type": "WEEKLY",
        "ce_key": f"{suffix}-ce", "pe_key": f"{suffix}-pe",
    }


def test_pair_rollover_gets_independent_cooldown_while_history_is_preserved():
    store = EarlyImpulseSignalStore(cooldown_seconds=60, signal_ttl_seconds=300)
    old_pair = _pair("2026-12-03", "old")
    new_pair = _pair("2026-12-10", "new")

    assert store.publish(_signal(option_pair_selection=old_pair, feed_epoch=4), now=100)
    # Same pair and direction is still suppressed.
    assert not store.publish(_signal(option_pair_selection=dict(old_pair), feed_epoch=4), now=110)
    # A new exact CE/PE contract identity must not inherit that cooldown.
    assert store.publish(_signal(option_pair_selection=new_pair, feed_epoch=4), now=111)

    snapshot = store.snapshot(now=111)
    assert snapshot["signal_count"] == 2
    assert snapshot["signals"][0]["option_pair_selection"] == new_pair
    assert snapshot["signals"][1]["option_pair_selection"] == old_pair
    assert snapshot["suppressed_duplicate_count"] == 1


def test_same_pair_identity_with_different_mapping_order_shares_cooldown():
    store = EarlyImpulseSignalStore(cooldown_seconds=30)
    pair = _pair("2026-12-03", "same")
    reversed_pair = dict(reversed(list(pair.items())))
    assert store.publish(_signal(option_pair_selection=pair), now=100)
    assert not store.publish(_signal(option_pair_selection=reversed_pair), now=101)


def test_signal_store_validates_exact_pair_identity():
    bad_pairs = [
        {"underlying": "BANKNIFTY", "strike": 26000.0, "expiry": "2026-12-03",
         "expiry_type": "WEEKLY", "ce_key": "ce", "pe_key": "pe"},
        {"underlying": "NIFTY", "strike": True, "expiry": "2026-12-03",
         "expiry_type": "WEEKLY", "ce_key": "ce", "pe_key": "pe"},
        {"underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
         "expiry_type": "WEEKLY", "ce_key": "same", "pe_key": "same"},
    ]
    for pair in bad_pairs:
        with pytest.raises(ValueError):
            EarlyImpulseSignalStore().publish(
                _signal(option_pair_selection=pair), now=100
            )


def test_signal_ttl_does_not_evict_future_dated_item_on_clock_regression():
    store = EarlyImpulseSignalStore(signal_ttl_seconds=10)
    assert store.publish(_signal(), now=100)
    assert store.snapshot(now=95)["signal_count"] == 1
    assert store.snapshot(now=111)["signal_count"] == 0


def test_pair_rollover_does_not_bypass_feed_epoch_fence():
    store = EarlyImpulseSignalStore(cooldown_seconds=0)
    old_pair = _pair("2026-12-03", "old")
    new_pair = _pair("2026-12-10", "new")
    assert store.begin_epoch(8)
    assert store.publish(_signal(option_pair_selection=old_pair, feed_epoch=8), now=100)
    assert store.begin_epoch(9)
    assert not store.publish(_signal(option_pair_selection=new_pair, feed_epoch=8), now=101)
    assert store.publish(_signal(option_pair_selection=new_pair, feed_epoch=9), now=102)


def test_concurrent_same_pair_publications_accept_exactly_one_signal():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    store = EarlyImpulseSignalStore(cooldown_seconds=30)
    pair = _pair("2026-12-03", "parallel")
    workers = 16
    gate = Barrier(workers)

    def publish(index):
        gate.wait(timeout=5)
        return store.publish(
            _signal(option_pair_selection=pair, score=85 + index % 10),
            now=100,
        )

    with ThreadPoolExecutor(max_workers=workers) as pool:
        outcomes = list(pool.map(publish, range(workers)))

    snapshot = store.snapshot(now=100)
    assert sum(outcomes) == 1
    assert snapshot["signal_count"] == 1
    assert snapshot["suppressed_duplicate_count"] == workers - 1


def test_epoch_advance_and_stale_publication_are_serialized():
    from threading import Event, Thread

    store = EarlyImpulseSignalStore(cooldown_seconds=0)
    assert store.begin_epoch(20)
    entered = Event()
    advanced = Event()
    result = []

    def advance_epoch():
        entered.set()
        assert store.begin_epoch(21)
        advanced.set()

    def publish_old_epoch():
        assert entered.wait(timeout=5)
        assert advanced.wait(timeout=5)
        result.append(store.publish(_signal(feed_epoch=20), now=101))

    publisher = Thread(target=publish_old_epoch)
    advancer = Thread(target=advance_epoch)
    publisher.start()
    advancer.start()
    publisher.join(timeout=5)
    advancer.join(timeout=5)

    assert not publisher.is_alive()
    assert not advancer.is_alive()
    assert result == [False]
    snapshot = store.snapshot(now=101)
    assert snapshot["feed_epoch"] == 21
    assert snapshot["signal_count"] == 0
    assert snapshot["suppressed_duplicate_count"] == 1


def test_clear_and_publish_are_atomic_and_leave_a_consistent_store():
    from threading import Event, Thread

    store = EarlyImpulseSignalStore(cooldown_seconds=30)
    assert store.publish(_signal(), now=100)
    cleared = Event()
    published = []

    def clear_store():
        store.clear()
        cleared.set()

    def publish_after_clear():
        assert cleared.wait(timeout=5)
        published.append(store.publish(_signal(), now=101))

    clearer = Thread(target=clear_store)
    publisher = Thread(target=publish_after_clear)
    publisher.start()
    clearer.start()
    clearer.join(timeout=5)
    publisher.join(timeout=5)

    assert not clearer.is_alive()
    assert not publisher.is_alive()
    assert published == [True]
    snapshot = store.snapshot(now=101)
    assert snapshot["signal_count"] == 1
    assert snapshot["suppressed_duplicate_count"] == 0
    assert snapshot["feed_epoch"] is None


def test_concurrent_epoch_transitions_never_move_feed_epoch_backwards():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    store = EarlyImpulseSignalStore()
    gate = Barrier(3)

    def advance(epoch):
        gate.wait(timeout=5)
        return store.begin_epoch(epoch)

    with ThreadPoolExecutor(max_workers=2) as pool:
        low = pool.submit(advance, 30)
        high = pool.submit(advance, 31)
        gate.wait(timeout=5)
        low_result, high_result = low.result(timeout=5), high.result(timeout=5)

    assert store.snapshot()["feed_epoch"] == 31
    assert high_result is True
    assert low_result in {True, False}


def test_history_eviction_does_not_release_active_cooldown_key():
    store = EarlyImpulseSignalStore(max_signals=1, cooldown_seconds=30)
    assert store.publish(_signal(entry="first"), now=100)
    assert store.publish(_signal(direction="SELL", entry="second"), now=101)
    # The BUY record was evicted from history, but its cooldown remains active.
    assert store.snapshot(now=101)["signal_count"] == 1
    assert not store.publish(_signal(entry="third"), now=102)
    assert store.snapshot(now=102)["suppressed_duplicate_count"] == 1


def test_cooldown_ledger_is_bounded_under_pair_rotation_churn():
    store = EarlyImpulseSignalStore(max_signals=2, cooldown_seconds=60)
    capacity = store.snapshot(now=0)["cooldown_key_capacity"]
    accepted = 0
    for index in range(capacity + 20):
        pair = _pair(f"2026-12-{(index % 27) + 1:02d}", f"rotation-{index}")
        if store.publish(_signal(option_pair_selection=pair), now=100 + index):
            accepted += 1
        snapshot = store.snapshot(now=100 + index)
        assert snapshot["cooldown_key_count"] <= capacity
        assert snapshot["signal_count"] <= 2
    assert accepted == capacity
    assert store.snapshot(now=100 + capacity + 19)["cooldown_key_count"] <= capacity


def test_expired_cooldowns_are_reclaimed_before_capacity_rejection():
    store = EarlyImpulseSignalStore(max_signals=1, cooldown_seconds=10)
    capacity = store.snapshot(now=0)["cooldown_key_capacity"]
    for index in range(capacity):
        pair = _pair("2026-12-03", f"old-{index}")
        assert store.publish(_signal(option_pair_selection=pair), now=100 + index)
    assert store.snapshot(now=100 + capacity - 1)["cooldown_key_count"] == capacity

    fresh_pair = _pair("2026-12-10", "fresh")
    assert store.publish(
        _signal(option_pair_selection=fresh_pair),
        now=100 + capacity + 10,
    )
    assert store.snapshot(now=100 + capacity + 10)["cooldown_key_count"] <= capacity


def test_clock_regression_does_not_prune_future_cooldown_entries():
    store = EarlyImpulseSignalStore(cooldown_seconds=30)
    assert store.publish(_signal(), now=100)
    store.snapshot(now=90)
    assert not store.publish(_signal(score=90), now=110)
    assert store.snapshot(now=110)["cooldown_key_count"] == 1


def test_signal_ttl_expiry_does_not_clear_unexpired_cooldown():
    store = EarlyImpulseSignalStore(cooldown_seconds=60, signal_ttl_seconds=10)
    assert store.publish(_signal(), now=100)
    assert store.snapshot(now=111)["signal_count"] == 0
    assert store.snapshot(now=111)["cooldown_key_count"] == 1
    assert not store.publish(_signal(score=90), now=120)
    assert store.publish(_signal(score=91), now=161)


def test_published_consumer_generation_requires_feed_epoch():
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(
            _signal(consumer_generation=3), now=100
        )
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(
            _signal(feed_epoch=7, consumer_generation=0), now=100
        )


def test_usable_option_pair_signal_requires_pair_identity_and_frame_timestamp():
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(
            _signal(
                feed_epoch=7, consumer_generation=3,
                option_pair_evaluation_usable=True,
                option_pair_frame_received_ns=1_000_000_000,
            ),
            now=100,
        )
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(
            _signal(
                feed_epoch=7, consumer_generation=3,
                option_pair_selection=_pair("2026-12-03", "valid"),
                option_pair_evaluation_usable=True,
                option_pair_frame_received_ns=None,
            ),
            now=100,
        )


def test_published_signal_retains_complete_live_provenance():
    pair = _pair("2026-12-03", "audit")
    store = EarlyImpulseSignalStore()
    assert store.publish(
        _signal(
            feed_epoch=7, consumer_generation=3,
            option_pair_selection=pair,
            option_pair_evaluation_usable=True,
            option_pair_frame_received_ns=1_000_000_000,
        ),
        now=100,
    )
    signal = store.snapshot(now=100)["signals"][0]
    assert signal["feed_epoch"] == 7
    assert signal["consumer_generation"] == 3
    assert signal["option_pair_selection"] == pair
    assert signal["option_pair_evaluation_usable"] is True
    assert signal["option_pair_frame_received_ns"] == 1_000_000_000
