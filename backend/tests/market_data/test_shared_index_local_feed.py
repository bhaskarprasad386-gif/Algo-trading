from queue import Queue
from threading import Event
from time import monotonic, sleep, time_ns

import pytest

from app.market_data.common_strategy_feed import CommonStrategyMarketFeed
from app.market_data.contracts import InstrumentType, MarketDataRecord
from app.market_data.shared_index_local_feed import SharedIndexRunnerLocalFeedManager
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState


class FakeSharedRunner:
    def __init__(self, keys=()):
        self.state = SharedIndexMarketDataState()
        self.state.retain_instruments(keys)

    def publish(self, record):
        return self.state.on_record(record)


def _spot(token="999", timestamp=None, price=24000.0):
    feed = CommonStrategyMarketFeed("box-local-test", manager=object())
    descriptor = feed.descriptor(
        exchange="NSE",
        token=token,
        symbol="NIFTY",
        instrument_type="index",
        underlying="NIFTY",
    )
    record = MarketDataRecord(
        instrument=descriptor.key,
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=timestamp or time_ns(),
        ltp=price,
        underlying="NIFTY",
    )
    return descriptor, record


def test_local_feed_fans_out_only_shared_runner_records():
    descriptor, record = _spot()
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    feed = CommonStrategyMarketFeed("box-local-consumer", manager=manager)
    received = []
    arrived = Event()
    try:
        feed.start((descriptor,), lambda item: (received.append(item), arrived.set()))
        runner.publish(record)
        assert arrived.wait(1.0)
        assert received == [record]
        snapshot = manager.snapshot()
        assert snapshot["attached"] is True
        assert snapshot["consumer_count"] == 1
        assert snapshot["records_dispatched"] == 1
        assert snapshot["owns_broker_websocket"] is False
    finally:
        feed.stop()
        manager.close()


def test_local_feed_rejects_instruments_not_owned_by_shared_runner():
    descriptor, _record = _spot()
    runner = FakeSharedRunner(())
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    feed = CommonStrategyMarketFeed("box-invalid-universe", manager=manager)
    try:
        with pytest.raises(PermissionError, match="currently owned by SharedIndexMarketDataRunner"):
            feed.start((descriptor,), lambda _item: None)
        assert manager.snapshot()["consumer_count"] == 0
        assert manager.registry.get(descriptor.key) is None
    finally:
        feed.stop()
        manager.close()


def test_queue_overflow_is_isolated_to_the_slow_consumer():
    descriptor, first = _spot("998")
    _descriptor2, second = _spot("998", first.timestamp_ns + 1, 24001.0)
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=1)
    manager.attach()
    # Keep this test deterministic: inspect the bounded consumer mailboxes
    # directly without starting their dispatch workers.
    manager._ensure_worker_locked = lambda _consumer: None
    manager.register_normalized_callback("slow-scanner", lambda _item: None)
    manager.register_normalized_callback("healthy-scanner", lambda _item: None)
    manager.subscribe("slow-scanner", (descriptor.key,))
    manager.subscribe("healthy-scanner", (descriptor.key,))
    manager._queues["slow-scanner"] = Queue(maxsize=1)
    manager._queues["healthy-scanner"] = Queue(maxsize=1)
    try:
        manager._queues["slow-scanner"].put_nowait(first)
        manager._on_record(second)
        slow = manager._queues["slow-scanner"].get_nowait()
        healthy = manager._queues["healthy-scanner"].get_nowait()
        assert slow[0] is second
        assert healthy[0] is second
        assert manager.snapshot()["consumers"]["slow-scanner"]["queue_dropped"] == 1
        assert manager.snapshot()["consumers"]["healthy-scanner"]["queue_dropped"] == 0
    finally:
        manager.close()


def test_high_rate_publication_keeps_latest_tick_and_scopes_overflow_counts():
    descriptor, first = _spot("993")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=1)
    manager.attach()
    consumer_names = tuple(f"scanner-{index}" for index in range(12))
    # Isolate the publisher hot path from scheduling variability: bounded
    # mailboxes are filled directly and no callback worker is started.
    manager._ensure_worker_locked = lambda _consumer: None
    for name in consumer_names:
        manager.register_normalized_callback(name, lambda _item: None)
        manager.subscribe(name, (descriptor.key,))
        manager._queues[name] = Queue(maxsize=1)

    latest = first
    try:
        for index in range(1, 1001):
            latest = _spot("993", first.timestamp_ns + index, 24000.0 + index)[1]
            manager._on_record(latest)

        snapshot = manager.snapshot()
        assert snapshot["queue_dropped"] == 999 * len(consumer_names)
        assert snapshot["queue_depth"] == len(consumer_names)
        for name in consumer_names:
            assert manager._queues[name].get_nowait()[0] is latest
            assert snapshot["consumers"][name]["queue_dropped"] == 999
    finally:
        manager.close()


def test_callback_failure_is_counted_only_for_its_consumer():
    descriptor, record = _spot("997")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    failed = Event()
    good = Event()
    try:
        manager.register_normalized_callback(
            "failing-scanner",
            lambda _item: (_ for _ in ()).throw(RuntimeError("consumer failure")),
        )
        manager.register_normalized_callback("healthy-scanner", lambda _item: good.set())
        manager.subscribe("failing-scanner", (descriptor.key,))
        manager.subscribe("healthy-scanner", (descriptor.key,))
        runner.publish(record)
        assert good.wait(1.0)
        # Allow the independent failing worker to record its exception.
        import time
        deadline = time.monotonic() + 1.0
        while manager.snapshot()["consumers"]["failing-scanner"]["callback_errors"] == 0 and time.monotonic() < deadline:
            time.sleep(0.005)
        snapshot = manager.snapshot()
        assert snapshot["consumers"]["failing-scanner"]["callback_errors"] == 1
        assert snapshot["consumers"]["healthy-scanner"]["callback_errors"] == 0
    finally:
        manager.close()



def test_sustained_burst_behind_blocked_consumer_keeps_publisher_nonblocking():
    descriptor, first = _spot("986")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=2)
    manager.attach()
    slow_started = Event()
    release_slow = Event()
    healthy_received_latest = Event()
    healthy_records = []

    def slow_callback(_item):
        slow_started.set()
        assert release_slow.wait(3.0)

    def healthy_callback(item):
        healthy_records.append(item)
        if item.ltp == 24100.0:
            healthy_received_latest.set()

    try:
        manager.register_normalized_callback("slow-scanner", slow_callback)
        manager.register_normalized_callback("healthy-scanner", healthy_callback)
        manager.subscribe("slow-scanner", (descriptor.key,))
        manager.subscribe("healthy-scanner", (descriptor.key,))

        runner.publish(first)
        assert slow_started.wait(1.0)
        deadline = monotonic() + 1.0
        while not healthy_records and monotonic() < deadline:
            sleep(0.005)
        assert healthy_records, "healthy consumer did not receive the initial tick"

        # Hold the slow callback while publishing a burst much larger than its
        # bounded mailbox. The Shared Runner publisher must never wait for it.
        started = monotonic()
        latest = first
        for index in range(1, 101):
            latest = _spot("986", first.timestamp_ns + index, 24000.0 + index)[1]
            runner.publish(latest)
        burst_elapsed = monotonic() - started
        assert burst_elapsed < 1.0, "blocked consumer stalled the Shared Runner publisher"

        # Publish a recognizable final record after the burst. The healthy
        # worker must continue draining independently while the slow worker
        # remains blocked and only its own mailbox reports overflow.
        final_record = _spot("986", first.timestamp_ns + 101, 24100.0)[1]
        runner.publish(final_record)
        assert healthy_received_latest.wait(1.0)
        snapshot = manager.snapshot()
        assert snapshot["consumers"]["slow-scanner"]["queue_dropped"] >= 1
        assert snapshot["consumers"]["healthy-scanner"]["callback_errors"] == 0
        assert snapshot["consumers"]["healthy-scanner"]["worker_alive"] is True
        assert snapshot["consumers"]["slow-scanner"]["worker_alive"] is True
    finally:
        release_slow.set()
        manager.close()


def test_blocked_consumer_callback_does_not_block_healthy_consumer():
    descriptor, record = _spot("996")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=2)
    manager.attach()
    slow_started = Event()
    release_slow = Event()
    healthy_received = Event()

    def slow_callback(_item):
        slow_started.set()
        assert release_slow.wait(2.0)

    try:
        manager.register_normalized_callback("slow-scanner", slow_callback)
        manager.register_normalized_callback("healthy-scanner", lambda _item: healthy_received.set())
        manager.subscribe("slow-scanner", (descriptor.key,))
        manager.subscribe("healthy-scanner", (descriptor.key,))
        runner.publish(record)
        assert slow_started.wait(1.0)
        assert healthy_received.wait(1.0), "healthy consumer was blocked by slow callback"
        assert manager.snapshot()["consumers"]["healthy-scanner"]["worker_alive"] is True
    finally:
        release_slow.set()
        manager.close()


def test_clearing_one_consumer_keeps_other_consumer_running():
    descriptor, record = _spot("995")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    removed_called = Event()
    healthy_received = Event()
    try:
        manager.register_normalized_callback("removed-scanner", lambda _item: removed_called.set())
        manager.register_normalized_callback("healthy-scanner", lambda _item: healthy_received.set())
        manager.subscribe("removed-scanner", (descriptor.key,))
        manager.subscribe("healthy-scanner", (descriptor.key,))
        manager.clear_consumer("removed-scanner")

        runner.publish(record)
        assert healthy_received.wait(1.0)
        assert not removed_called.is_set()
        snapshot = manager.snapshot()
        assert "removed-scanner" not in snapshot["consumers"]
        assert snapshot["consumers"]["healthy-scanner"]["worker_alive"] is True
        assert snapshot["consumer_count"] == 1
    finally:
        manager.close()



def test_close_returns_within_bound_when_consumer_callback_is_blocked():
    descriptor, record = _spot("992")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    callback_started = Event()
    release_callback = Event()

    def blocked_callback(_item):
        callback_started.set()
        release_callback.wait(3.0)

    manager.register_normalized_callback("blocked-at-shutdown", blocked_callback)
    manager.subscribe("blocked-at-shutdown", (descriptor.key,))
    runner.publish(record)
    assert callback_started.wait(1.0)

    import time
    started = time.monotonic()
    manager.close()
    elapsed = time.monotonic() - started

    try:
        assert elapsed < 1.8
        snapshot = manager.snapshot()
        assert snapshot["closed"] is True
        assert snapshot["consumer_count"] == 0
        assert snapshot["subscription_count"] == 0
    finally:
        # Python cannot forcibly terminate a callback thread; release the
        # test callback so the daemon worker can exit cleanly.
        release_callback.set()


def test_consumer_restart_waits_for_retired_blocked_worker_to_exit():
    from threading import Thread
    import time

    descriptor, record = _spot("994")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    callback_started = Event()
    release_callback = Event()
    clear_finished = Event()
    restarted_callback = Event()

    def blocking_callback(_item):
        callback_started.set()
        assert release_callback.wait(3.0)

    try:
        manager.register_normalized_callback("restartable", blocking_callback)
        manager.subscribe("restartable", (descriptor.key,))
        runner.publish(record)
        assert callback_started.wait(1.0)

        retired_worker = manager._workers["restartable"]
        retired_queue = manager._queues["restartable"]
        retired_stop = manager._stops["restartable"]
        clearer = Thread(
            target=lambda: (manager.clear_consumer("restartable"), clear_finished.set()),
            daemon=True,
        )
        clearer.start()

        # OFF is a callback barrier: it must not return while user callback is
        # still executing. The old worker remains the sole owner meanwhile.
        deadline = time.monotonic() + 1.0
        while not retired_stop.is_set() and time.monotonic() < deadline:
            time.sleep(0.005)
        assert retired_stop.is_set()
        assert retired_worker.is_alive()
        assert not clear_finished.is_set()
        assert manager._workers["restartable"] is retired_worker
        assert "restartable" not in manager._queues
        assert retired_queue.qsize() == 0

        manager.register_normalized_callback(
            "restartable", lambda _item: restarted_callback.set()
        )
        with pytest.raises(RuntimeError, match="still stopping"):
            manager.subscribe("restartable", (descriptor.key,))
        assert manager._workers["restartable"] is retired_worker

        release_callback.set()
        clearer.join(timeout=1.0)
        retired_worker.join(timeout=1.0)
        assert clear_finished.is_set()
        assert not clearer.is_alive()
        assert not retired_worker.is_alive()
        assert manager._workers.get("restartable") is None

        manager.subscribe("restartable", (descriptor.key,))
        runner.publish(_spot("994", record.timestamp_ns + 1, 24001.0)[1])
        assert restarted_callback.wait(1.0)
    finally:
        release_callback.set()
        manager.close()

def test_consumer_can_clear_itself_from_callback_without_deadlock_or_affecting_peer():
    descriptor, record = _spot("991")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    self_stopped = Event()
    peer_received = Event()

    def stop_from_callback(_item):
        manager.clear_consumer("self-stopping")
        self_stopped.set()

    try:
        manager.register_normalized_callback("self-stopping", stop_from_callback)
        manager.register_normalized_callback("peer", lambda _item: peer_received.set())
        manager.subscribe("self-stopping", (descriptor.key,))
        manager.subscribe("peer", (descriptor.key,))

        runner.publish(record)

        assert self_stopped.wait(1.0), "self-stop deadlocked the consumer worker"
        assert peer_received.wait(1.0), "self-stop affected the peer consumer"
        snapshot = manager.snapshot()
        assert "self-stopping" not in snapshot["consumers"]
        assert snapshot["consumers"]["peer"]["worker_alive"] is True

        # Once the self-stopping worker has returned from its callback, the
        # same consumer identity can be registered and started again.
        import time
        deadline = time.monotonic() + 1.0
        while manager._workers.get("self-stopping") is not None and time.monotonic() < deadline:
            time.sleep(0.005)
        assert "self-stopping" not in manager._workers
        assert "self-stopping" not in manager._stops
        assert "self-stopping" not in manager._queues
        restarted = Event()
        manager.register_normalized_callback("self-stopping", lambda _item: restarted.set())
        manager.subscribe("self-stopping", (descriptor.key,))
        runner.publish(_spot("991", record.timestamp_ns + 1, 24001.0)[1])
        assert restarted.wait(1.0)
    finally:
        manager.close()


def test_callback_exception_does_not_kill_same_consumer_worker():
    descriptor, first = _spot("990")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    second_received = Event()
    calls = []

    def recoverable_callback(record):
        calls.append(record)
        if len(calls) == 1:
            raise RuntimeError("transient scanner failure")
        second_received.set()

    try:
        manager.register_normalized_callback("recoverable-scanner", recoverable_callback)
        manager.subscribe("recoverable-scanner", (descriptor.key,))
        original_worker = manager._workers["recoverable-scanner"]

        runner.publish(first)
        import time
        deadline = time.monotonic() + 1.0
        while manager.snapshot()["consumers"]["recoverable-scanner"]["callback_errors"] == 0 and time.monotonic() < deadline:
            time.sleep(0.005)

        assert manager.snapshot()["consumers"]["recoverable-scanner"]["callback_errors"] == 1
        assert original_worker.is_alive()

        second = _spot("990", first.timestamp_ns + 1, 24001.0)[1]
        runner.publish(second)

        assert second_received.wait(1.0)
        assert calls == [first, second]
        snapshot = manager.snapshot()
        assert snapshot["consumers"]["recoverable-scanner"]["callback_errors"] == 1
        assert snapshot["records_dispatched"] == 1
        assert snapshot["consumers"]["recoverable-scanner"]["worker_alive"] is True
        assert manager._workers["recoverable-scanner"] is original_worker
    finally:
        manager.close()


def test_only_one_manager_can_own_shared_state_publish_wrapper_at_a_time():
    runner = FakeSharedRunner()
    original_publish = runner.state._publish
    first = SharedIndexRunnerLocalFeedManager(runner)
    second = SharedIndexRunnerLocalFeedManager(runner)

    first.attach()
    first_wrapper = runner.state._publish
    assert first_wrapper is not original_publish

    with pytest.raises(RuntimeError, match="already has an attached local feed manager"):
        second.attach()
    assert runner.state._publish is first_wrapper

    first.close()
    assert runner.state._publish is original_publish

    # A replacement manager can attach only after the previous owner releases
    # the state callback, and it restores the same original callback on close.
    second.attach()
    second_wrapper = runner.state._publish
    assert second_wrapper is not original_publish
    second.close()
    assert runner.state._publish is original_publish


def test_closed_manager_cannot_reattach_to_shared_state():
    runner = FakeSharedRunner()
    original_publish = runner.state._publish
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    manager.close()

    with pytest.raises(RuntimeError, match="manager is closed"):
        manager.attach()
    assert runner.state._publish is original_publish

def test_close_detaches_publish_hook_before_waiting_for_blocked_callback():
    descriptor, record = _spot("989")
    runner = FakeSharedRunner((descriptor.key,))
    original_publish = runner.state._publish
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    callback_started = Event()
    release_callback = Event()
    callback_calls = []

    def blocked_callback(item):
        callback_calls.append(item)
        callback_started.set()
        assert release_callback.wait(2.0)

    manager.register_normalized_callback("shutdown-blocked", blocked_callback)
    manager.subscribe("shutdown-blocked", (descriptor.key,))
    runner.publish(record)
    assert callback_started.wait(1.0)

    worker = manager._workers["shutdown-blocked"]
    manager.close()

    # The shared publication hook is detached before close waits for workers.
    assert runner.state._publish is original_publish
    assert manager.snapshot()["closed"] is True
    assert manager.snapshot()["consumer_count"] == 0

    # A later shared publication cannot enqueue another callback after close.
    runner.publish(_spot("989", record.timestamp_ns + 1, 24001.0)[1])
    assert callback_calls == [record]

    release_callback.set()
    worker.join(timeout=1.0)
    assert not worker.is_alive()
    assert callback_calls == [record]



def test_queued_tick_from_previous_runner_generation_is_rejected_for_same_key():
    descriptor, first = _spot("988")
    _descriptor, queued_old = _spot("988", first.timestamp_ns + 1, 24001.0)
    _descriptor, fresh = _spot("988", first.timestamp_ns + 2, 24002.0)

    runner = FakeSharedRunner((descriptor.key,))
    runner._run_generation = 1
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    callback_started = Event()
    release_callback = Event()
    fresh_received = Event()
    received = []

    def callback(record):
        received.append(record)
        if record is first:
            callback_started.set()
            assert release_callback.wait(2.0)
        elif record is fresh:
            fresh_received.set()

    try:
        manager.register_normalized_callback("generation-fenced", callback)
        manager.subscribe("generation-fenced", (descriptor.key,))
        runner.publish(first)
        assert callback_started.wait(1.0)

        # This event is accepted into the old worker queue before restart.
        runner.publish(queued_old)
        assert manager.snapshot()["queue_depth"] == 1

        # Simulate Shared Runner stop/start while the instrument key is retained.
        runner._run_generation = 2
        release_callback.set()
        runner.publish(fresh)

        assert fresh_received.wait(1.0)
        assert received == [first, fresh]
        assert queued_old not in received
    finally:
        release_callback.set()
        manager.close()



def test_queue_saturation_and_runner_generation_fence_preserve_peer_consumer():
    descriptor, first = _spot("987")
    runner = FakeSharedRunner((descriptor.key,))
    runner._run_generation = 1
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=2)
    manager.attach()

    slow_started = Event()
    release_slow = Event()
    slow_fresh_received = Event()
    peer_received_tick = Event()
    slow_received = []
    peer_received = []

    def slow_callback(record):
        slow_received.append(record)
        if record is first:
            slow_started.set()
            assert release_slow.wait(3.0)
        elif record.symbol == "NIFTY" and record.ltp == 25000.0:
            slow_fresh_received.set()

    def peer_callback(record):
        peer_received.append(record)
        peer_received_tick.set()

    try:
        manager.register_normalized_callback("saturated-scanner", slow_callback)
        manager.register_normalized_callback("healthy-peer", peer_callback)
        manager.subscribe("saturated-scanner", (descriptor.key,))
        manager.subscribe("healthy-peer", (descriptor.key,))

        runner.publish(first)
        assert slow_started.wait(1.0)
        assert peer_received_tick.wait(1.0)
        assert peer_received == [first]

        # Keep the slow callback blocked while overflowing only its bounded
        # queue. Wait for the peer after each publication so its queue cannot
        # overflow and peer isolation is deterministic.
        queued_old = []
        for index in range(1, 10):
            record = _spot("987", first.timestamp_ns + index, 24000.0 + index)[1]
            queued_old.append(record)
            peer_received_tick.clear()
            runner.publish(record)
            assert peer_received_tick.wait(1.0)

        saturated = manager.snapshot()["consumers"]["saturated-scanner"]
        assert saturated["queue_depth"] == 2
        assert saturated["queue_dropped"] == 7
        assert peer_received == [first, *queued_old]

        # Retain the same instrument key but advance the Shared Runner epoch.
        # Any old envelopes still waiting behind the blocked callback must be
        # fenced, while the healthy peer continues receiving current ticks.
        runner._run_generation = 2
        peer_received_tick.clear()
        release_slow.set()
        # Let the worker dequeue and generation-fence every old envelope
        # before publishing the first new-epoch tick. Otherwise the fresh
        # tick can legitimately evict one old queued record and increment
        # queue_dropped a second time after the initial saturation assertion.
        drain_deadline = monotonic() + 1.0
        while (
            manager.snapshot()["consumers"]["saturated-scanner"]["queue_depth"]
            and monotonic() < drain_deadline
        ):
            sleep(0.001)
        assert manager.snapshot()["consumers"]["saturated-scanner"]["queue_depth"] == 0
        fresh = _spot("987", first.timestamp_ns + 10, 25000.0)[1]
        runner.publish(fresh)

        assert slow_fresh_received.wait(1.0)
        assert peer_received_tick.wait(1.0)
        assert slow_received == [first, fresh]
        assert peer_received == [first, *queued_old, fresh]

        metrics = manager.snapshot()["consumers"]
        assert metrics["saturated-scanner"]["queue_dropped"] == 7
        assert metrics["healthy-peer"]["queue_dropped"] == 0
        assert metrics["healthy-peer"]["callback_errors"] == 0
    finally:
        release_slow.set()
        manager.close()


def test_runner_generation_read_waits_for_shared_epoch_commit_lock():
    from threading import RLock, Thread

    descriptor, _record = _spot("995")

    class _Runner(FakeSharedRunner):
        def __init__(self):
            super().__init__((descriptor.key,))
            self._generation_lock = RLock()
            self._run_generation = 41

    runner = _Runner()
    manager = SharedIndexRunnerLocalFeedManager(runner)
    started = Event()
    completed = Event()
    observed = []

    def read_generation():
        started.set()
        observed.append(manager._runner_generation())
        completed.set()

    try:
        with runner._generation_lock:
            worker = Thread(target=read_generation)
            worker.start()
            assert started.wait(1.0)
            assert not completed.wait(0.05)
        worker.join(timeout=1.0)
        assert completed.is_set()
        assert observed == [41]
    finally:
        manager.close()


def test_dispatch_records_queue_wait_separately_from_callback_duration():
    import time

    descriptor, first = _spot("986")
    _descriptor, second = _spot("986", first.timestamp_ns + 1, 24001.0)
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=2)
    manager.attach()
    first_started = Event()
    release_first = Event()
    second_received = Event()

    def callback(record):
        if record is first:
            first_started.set()
            assert release_first.wait(2.0)
        elif record is second:
            second_received.set()

    try:
        manager.register_normalized_callback("latency-observer", callback)
        manager.subscribe("latency-observer", (descriptor.key,))
        runner.publish(first)
        assert first_started.wait(1.0)
        runner.publish(second)
        time.sleep(0.02)
        release_first.set()
        assert second_received.wait(1.0)

        metrics = manager.snapshot()["consumers"]["latency-observer"]
        assert metrics["queue_wait_samples"] == 2
        assert metrics["last_queue_wait_ms"] >= 10
        assert metrics["max_queue_wait_ms"] >= metrics["last_queue_wait_ms"]
        assert metrics["queue_dropped"] == 0
    finally:
        release_first.set()
        manager.close()




def test_queued_tick_from_previous_consumer_generation_is_rejected():
    from threading import Thread

    descriptor, record = _spot("985")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    received = []
    manager.register_normalized_callback("consumer-restart", received.append)

    # Hold worker creation so the envelope remains queued until after clear.
    manager._ensure_worker_locked = lambda _consumer: None
    manager.subscribe("consumer-restart", (descriptor.key,))
    manager._queues["consumer-restart"] = Queue(maxsize=2)

    try:
        manager._on_record(record)
        old_queue = manager._queues["consumer-restart"]
        assert old_queue.qsize() == 1

        # clear_consumer advances the generation and removes callback,
        # subscription and queue ownership before the old worker can dispatch.
        manager.clear_consumer("consumer-restart")
        assert manager._consumer_generations["consumer-restart"] == 1

        worker_stop = Event()
        worker = Thread(
            target=manager._dispatch_loop,
            args=("consumer-restart", old_queue, worker_stop),
            daemon=True,
        )
        worker.start()
        old_queue.join()
        worker_stop.set()
        worker.join(timeout=1.0)

        assert not worker.is_alive()
        assert received == []
        assert manager.snapshot()["records_dispatched"] == 0
    finally:
        manager.close()


def test_replacement_manager_can_attach_while_closed_manager_worker_retires():
    descriptor, first = _spot("984")
    _descriptor, second = _spot("984", first.timestamp_ns + 1, 24001.0)
    runner = FakeSharedRunner((descriptor.key,))
    original_publish = runner.state._publish
    old_manager = SharedIndexRunnerLocalFeedManager(runner)
    old_manager.attach()
    old_started = Event()
    release_old = Event()
    old_calls = []

    def old_callback(record):
        old_calls.append(record)
        old_started.set()
        assert release_old.wait(2.0)

    old_manager.register_normalized_callback("old-owner", old_callback)
    old_manager.subscribe("old-owner", (descriptor.key,))
    runner.publish(first)
    assert old_started.wait(1.0)
    old_worker = old_manager._workers["old-owner"]

    # close detaches the shared hook and returns after its bounded join even
    # though user callback is still blocked. Ownership can then transfer.
    old_manager.close()
    assert old_worker.is_alive()
    assert runner.state._publish is original_publish

    new_manager = SharedIndexRunnerLocalFeedManager(runner)
    new_manager.attach()
    new_received = Event()
    new_calls = []
    try:
        new_manager.register_normalized_callback(
            "new-owner",
            lambda record: (new_calls.append(record), new_received.set()),
        )
        new_manager.subscribe("new-owner", (descriptor.key,))
        runner.publish(second)

        assert new_received.wait(1.0)
        assert new_calls == [second]
        assert old_calls == [first]
        assert new_manager.snapshot()["attached"] is True
        assert new_manager.snapshot()["records_dispatched"] == 1
    finally:
        release_old.set()
        old_worker.join(timeout=1.0)
        new_manager.close()

    assert not old_worker.is_alive()
    assert runner.state._publish is original_publish


def test_inflight_publish_finishing_after_close_cannot_enqueue_retired_record():
    from threading import Thread

    descriptor, record = _spot("983")
    runner = FakeSharedRunner((descriptor.key,))
    original_publish = runner.state._publish
    original_entered = Event()
    release_original = Event()
    original_calls = []

    def blocked_original(item):
        original_calls.append(item)
        original_entered.set()
        assert release_original.wait(2.0)

    runner.state._publish = blocked_original
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    received = []
    manager.register_normalized_callback("close-race", received.append)
    manager.subscribe("close-race", (descriptor.key,))
    publisher = Thread(target=lambda: runner.publish(record), daemon=True)

    try:
        publisher.start()
        assert original_entered.wait(1.0)

        # The wrapper has already entered the original publisher, but has not
        # reached its finally-block fanout yet. close must fence that tail.
        manager.close()
        assert runner.state._publish is blocked_original
        release_original.set()
        publisher.join(timeout=1.0)

        assert not publisher.is_alive()
        assert original_calls == [record]
        assert received == []
        assert manager.snapshot()["closed"] is True
        assert manager.snapshot()["records_dispatched"] == 0
    finally:
        release_original.set()
        publisher.join(timeout=1.0)
        manager.close()
        runner.state._publish = original_publish


def test_concurrent_managers_have_exactly_one_publish_hook_owner():
    from threading import Barrier, Thread

    descriptor, record = _spot("982")
    runner = FakeSharedRunner((descriptor.key,))
    original_publish = runner.state._publish
    managers = [
        SharedIndexRunnerLocalFeedManager(runner),
        SharedIndexRunnerLocalFeedManager(runner),
    ]
    gate = Barrier(3)
    outcomes = []

    def attach(manager):
        gate.wait()
        try:
            manager.attach()
            outcomes.append((manager, "attached"))
        except RuntimeError as exc:
            outcomes.append((manager, str(exc)))

    workers = [Thread(target=attach, args=(manager,), daemon=True) for manager in managers]
    try:
        for worker in workers:
            worker.start()
        gate.wait()
        for worker in workers:
            worker.join(timeout=1.0)
            assert not worker.is_alive()

        winners = [manager for manager, result in outcomes if result == "attached"]
        rejected = [result for _manager, result in outcomes if result != "attached"]
        assert len(winners) == 1
        assert rejected == ["SharedIndexMarketDataState already has an attached local feed manager"]
        winner = winners[0]
        loser = next(manager for manager in managers if manager is not winner)
        assert getattr(runner.state, "_shared_index_local_feed_manager_owner") is winner
        assert winner.snapshot()["attached"] is True
        assert loser.snapshot()["attached"] is False

        received = []
        arrived = Event()
        winner.register_normalized_callback(
            "single-owner", lambda item: (received.append(item), arrived.set())
        )
        winner.subscribe("single-owner", (descriptor.key,))
        runner.publish(record)
        assert arrived.wait(1.0)
        assert received == [record]

        winner.close()
        assert runner.state._publish is original_publish
        # The rejected manager remains reusable after ownership is released.
        loser.attach()
        assert getattr(runner.state, "_shared_index_local_feed_manager_owner") is loser
    finally:
        for manager in managers:
            manager.close()
    assert runner.state._publish is original_publish


def test_concurrent_attach_and_close_always_leave_manager_detached_and_closed():
    from threading import Barrier, Thread

    descriptor, _record = _spot("981")
    runner = FakeSharedRunner((descriptor.key,))
    original_publish = runner.state._publish
    manager = SharedIndexRunnerLocalFeedManager(runner)
    gate = Barrier(3)
    attach_errors = []

    def attach():
        gate.wait()
        try:
            manager.attach()
        except RuntimeError as exc:
            attach_errors.append(str(exc))

    def close():
        gate.wait()
        manager.close()

    attach_worker = Thread(target=attach, daemon=True)
    close_worker = Thread(target=close, daemon=True)
    attach_worker.start()
    close_worker.start()
    gate.wait()
    attach_worker.join(timeout=1.0)
    close_worker.join(timeout=1.0)

    assert not attach_worker.is_alive()
    assert not close_worker.is_alive()
    assert attach_errors in ([], ["local feed manager is closed"])
    snapshot = manager.snapshot()
    assert snapshot["closed"] is True
    assert snapshot["attached"] is False
    assert runner.state._publish is original_publish
    assert getattr(runner.state, "_shared_index_local_feed_manager_owner", None) is None


def test_retiring_worker_completes_queue_accounting_for_discarded_records():
    descriptor, first = _spot("980")
    _descriptor, second = _spot("980", first.timestamp_ns + 1, 24001.0)
    _descriptor, third = _spot("980", first.timestamp_ns + 2, 24002.0)
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=3)
    manager.attach()
    callback_started = Event()
    release_callback = Event()
    received = []

    def blocked_callback(record):
        received.append(record)
        callback_started.set()
        assert release_callback.wait(2.0)

    try:
        manager.register_normalized_callback("queue-retirement", blocked_callback)
        manager.subscribe("queue-retirement", (descriptor.key,))
        queue = manager._queues["queue-retirement"]
        worker = manager._workers["queue-retirement"]

        runner.publish(first)
        assert callback_started.wait(1.0)
        runner.publish(second)
        runner.publish(third)
        assert queue.qsize() == 2

        # OFF invalidates the generation immediately, then waits for the
        # already-running callback to leave its per-consumer execution gate.
        from threading import Thread
        clear_done = Event()
        clearer = Thread(
            target=lambda: (manager.clear_consumer("queue-retirement"), clear_done.set()),
            daemon=True,
        )
        clearer.start()
        assert not clear_done.wait(0.05)
        assert worker.is_alive()
        release_callback.set()
        clearer.join(timeout=1.0)
        worker.join(timeout=1.0)
        assert clear_done.is_set()
        assert not clearer.is_alive()
        assert not worker.is_alive()

        queue.join()
        assert queue.qsize() == 0
        assert received == [first]
        assert "queue-retirement" not in manager._workers
        assert "queue-retirement" not in manager._queues
    finally:
        release_callback.set()
        manager.close()


def test_consumer_clear_serializes_with_inflight_queue_enqueue():
    from threading import Thread

    descriptor, record = _spot("979")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    manager._ensure_worker_locked = lambda _consumer: None
    manager.register_normalized_callback("enqueue-clear-race", lambda _item: None)
    manager.subscribe("enqueue-clear-race", (descriptor.key,))
    queue = Queue(maxsize=2)
    manager._queues["enqueue-clear-race"] = queue

    enqueue_entered = Event()
    release_enqueue = Event()
    clear_attempted = Event()
    clear_done = Event()
    original_put = queue.put_nowait

    def blocked_put(item):
        enqueue_entered.set()
        assert release_enqueue.wait(2.0)
        return original_put(item)

    queue.put_nowait = blocked_put
    publisher = Thread(target=manager._on_record, args=(record,), daemon=True)

    def clear():
        clear_attempted.set()
        manager.clear_consumer("enqueue-clear-race")
        clear_done.set()

    clearer = Thread(target=clear, daemon=True)
    try:
        publisher.start()
        assert enqueue_entered.wait(1.0)
        clearer.start()
        assert clear_attempted.wait(1.0)

        # The publisher owns the manager lock through the non-blocking queue
        # insertion. Consumer retirement cannot pass it and return first.
        assert not clear_done.wait(0.05)
        release_enqueue.set()
        publisher.join(timeout=1.0)
        clearer.join(timeout=1.0)

        assert not publisher.is_alive()
        assert not clearer.is_alive()
        assert clear_done.is_set()
        assert queue.qsize() == 1
        assert manager._consumer_generations["enqueue-clear-race"] == 1
        assert "enqueue-clear-race" not in manager._queues

        # The test intentionally disabled worker creation; account for the
        # single pre-retirement envelope explicitly.
        queue.get_nowait()
        queue.task_done()
        queue.join()
    finally:
        release_enqueue.set()
        publisher.join(timeout=1.0)
        clearer.join(timeout=1.0)
        manager.close()


def test_concurrent_publishers_preserve_each_consumer_mailbox_without_overflow():
    from threading import Barrier, Thread

    descriptor, seed = _spot("978")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=512)
    manager.attach()
    manager._ensure_worker_locked = lambda _consumer: None
    consumer_names = ("nifty-scanner-a", "nifty-scanner-b")
    queues = {name: Queue(maxsize=512) for name in consumer_names}
    for name in consumer_names:
        manager.register_normalized_callback(name, lambda _item: None)
        manager.subscribe(name, (descriptor.key,))
        manager._queues[name] = queues[name]

    publisher_count = 8
    records_per_publisher = 40
    gate = Barrier(publisher_count + 1)
    records = [
        _spot("978", seed.timestamp_ns + 1 + publisher * records_per_publisher + index)[1]
        for publisher in range(publisher_count)
        for index in range(records_per_publisher)
    ]
    threads = []

    def publish_batch(batch):
        gate.wait()
        for record in batch:
            manager._on_record(record)

    try:
        for publisher in range(publisher_count):
            batch_start = publisher * records_per_publisher
            batch = records[batch_start:batch_start + records_per_publisher]
            thread = Thread(target=publish_batch, args=(batch,), daemon=True)
            threads.append(thread)
            thread.start()
        gate.wait()
        for thread in threads:
            thread.join(timeout=2.0)
            assert not thread.is_alive()

        snapshot = manager.snapshot()
        assert snapshot["queue_depth"] == len(records) * len(consumer_names)
        assert snapshot["queue_dropped"] == 0
        for name in consumer_names:
            queued_records = []
            while not queues[name].empty():
                envelope = queues[name].get_nowait()
                queued_records.append(envelope[0])
                queues[name].task_done()
            queues[name].join()
            assert len(queued_records) == len(records)
            assert {id(item) for item in queued_records} == {id(item) for item in records}
            assert snapshot["consumers"][name]["queue_dropped"] == 0
    finally:
        manager.close()


def test_concurrent_publishers_keep_overflow_accounting_exact_per_consumer():
    from threading import Barrier, Thread

    descriptor, seed = _spot("977")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=8)
    manager.attach()
    manager._ensure_worker_locked = lambda _consumer: None
    consumer_names = ("scanner-overflow-a", "scanner-overflow-b")
    queues = {name: Queue(maxsize=8) for name in consumer_names}
    for name in consumer_names:
        manager.register_normalized_callback(name, lambda _item: None)
        manager.subscribe(name, (descriptor.key,))
        manager._queues[name] = queues[name]

    publisher_count = 4
    records_per_publisher = 8
    total_records = publisher_count * records_per_publisher
    gate = Barrier(publisher_count + 1)
    records = [
        _spot("977", seed.timestamp_ns + 1 + publisher * records_per_publisher + index)[1]
        for publisher in range(publisher_count)
        for index in range(records_per_publisher)
    ]
    threads = []

    def publish_batch(batch):
        gate.wait()
        for record in batch:
            manager._on_record(record)

    try:
        for publisher in range(publisher_count):
            start = publisher * records_per_publisher
            thread = Thread(
                target=publish_batch,
                args=(records[start:start + records_per_publisher],),
                daemon=True,
            )
            threads.append(thread)
            thread.start()
        gate.wait()
        for thread in threads:
            thread.join(timeout=2.0)
            assert not thread.is_alive()

        snapshot = manager.snapshot()
        expected_drops = total_records - 8
        assert snapshot["queue_dropped"] == expected_drops * len(consumer_names)
        assert snapshot["queue_depth"] == 8 * len(consumer_names)
        for name in consumer_names:
            assert snapshot["consumers"][name]["queue_dropped"] == expected_drops
            assert queues[name].qsize() == 8
            while not queues[name].empty():
                queues[name].get_nowait()
                queues[name].task_done()
            queues[name].join()
    finally:
        manager.close()


def test_epoch_lock_wait_does_not_hold_manager_lock_or_block_consumer_clear():
    from threading import Lock, Thread

    descriptor, record = _spot("976")
    runner = FakeSharedRunner((descriptor.key,))
    underlying_lock = Lock()
    epoch_lock_entered = Event()

    class ObservedEpochLock:
        def __enter__(self):
            epoch_lock_entered.set()
            underlying_lock.acquire()
            return self

        def __exit__(self, *_exc):
            underlying_lock.release()

    runner._generation_lock = ObservedEpochLock()
    runner._run_generation = 7
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    manager._ensure_worker_locked = lambda _consumer: None
    manager.register_normalized_callback("epoch-lock-race", lambda _item: None)
    manager.subscribe("epoch-lock-race", (descriptor.key,))
    manager._queues["epoch-lock-race"] = Queue(maxsize=2)

    publisher_done = Event()
    clear_done = Event()
    underlying_lock.acquire()
    publisher = Thread(
        target=lambda: (manager._on_record(record), publisher_done.set()),
        daemon=True,
    )
    clearer = Thread(
        target=lambda: (manager.clear_consumer("epoch-lock-race"), clear_done.set()),
        daemon=True,
    )
    try:
        publisher.start()
        assert epoch_lock_entered.wait(1.0)

        # Publisher is blocked on the runner epoch lock. Consumer lifecycle
        # must still acquire the manager lock and retire its queue promptly.
        clearer.start()
        assert clear_done.wait(0.5)
        assert "epoch-lock-race" not in manager._queues

        underlying_lock.release()
        publisher.join(timeout=1.0)
        clearer.join(timeout=1.0)
        assert publisher_done.is_set()
        assert clear_done.is_set()
        assert manager.snapshot()["queue_depth"] == 0
    finally:
        if underlying_lock.locked():
            underlying_lock.release()
        publisher.join(timeout=1.0)
        clearer.join(timeout=1.0)
        manager.close()



def test_publish_waiting_on_epoch_lock_cannot_leak_into_recreated_consumer():
    from threading import Lock, Thread

    descriptor, stale_record = _spot("975")
    _descriptor, fresh_record = _spot("975", stale_record.timestamp_ns + 1, 24001.0)
    runner = FakeSharedRunner((descriptor.key,))
    underlying_lock = Lock()
    epoch_lock_entered = Event()

    class ObservedEpochLock:
        def __enter__(self):
            epoch_lock_entered.set()
            underlying_lock.acquire()
            return self

        def __exit__(self, *_exc):
            underlying_lock.release()

    runner._generation_lock = ObservedEpochLock()
    runner._run_generation = 11
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    old_received = []
    new_received = []
    new_arrived = Event()
    manager.register_normalized_callback("epoch-recreate", old_received.append)
    manager.subscribe("epoch-recreate", (descriptor.key,))

    publisher_done = Event()
    underlying_lock.acquire()
    publisher = Thread(
        target=lambda: (manager._on_record(stale_record), publisher_done.set()),
        daemon=True,
    )
    try:
        publisher.start()
        assert epoch_lock_entered.wait(1.0)

        # The publish captured the old consumer mailbox before waiting on the
        # epoch lock. Retire and recreate the same identity while it is blocked.
        manager.clear_consumer("epoch-recreate")
        manager.register_normalized_callback(
            "epoch-recreate",
            lambda item: (new_received.append(item), new_arrived.set()),
        )
        manager.subscribe("epoch-recreate", (descriptor.key,))

        underlying_lock.release()
        publisher.join(timeout=1.0)
        assert not publisher.is_alive()
        assert publisher_done.is_set()
        assert old_received == []
        assert new_received == []
        assert manager.snapshot()["queue_depth"] == 0

        runner._generation_lock = None
        runner.publish(fresh_record)
        assert new_arrived.wait(1.0)
        assert new_received == [fresh_record]
    finally:
        if underlying_lock.locked():
            underlying_lock.release()
        runner._generation_lock = None
        publisher.join(timeout=1.0)
        manager.close()

def test_consumer_reregistration_waits_for_retired_worker_and_recreates_gate():
    from threading import Thread
    import time

    descriptor, first = _spot("980")
    _descriptor, second = _spot("980", first.timestamp_ns + 1, 24001.0)
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    callback_started = Event()
    release_callback = Event()
    clear_finished = Event()
    restarted = Event()

    def blocked_callback(_record):
        callback_started.set()
        assert release_callback.wait(2.0)

    manager.register_normalized_callback("reusable", blocked_callback)
    manager.subscribe("reusable", (descriptor.key,))
    runner.publish(first)
    assert callback_started.wait(1.0)

    old_worker = manager._workers["reusable"]
    clear_thread = Thread(
        target=lambda: (manager.clear_consumer("reusable"), clear_finished.set()),
        daemon=True,
    )
    try:
        clear_thread.start()
        deadline = time.monotonic() + 1.0
        while not manager._stops["reusable"].is_set() and time.monotonic() < deadline:
            time.sleep(0.005)
        assert manager._stops["reusable"].is_set()
        assert not clear_finished.is_set()

        # A new subscription cannot inherit the retiring worker's queue/gate.
        try:
            manager.subscribe("reusable", (descriptor.key,))
        except RuntimeError as exc:
            assert "still stopping" in str(exc)
        else:
            raise AssertionError("re-registration must wait for old worker exit")

        release_callback.set()
        clear_thread.join(timeout=1.0)
        old_worker.join(timeout=1.0)
        assert clear_finished.is_set()
        assert not clear_thread.is_alive()
        assert not old_worker.is_alive()
        assert "reusable" not in manager._workers
        assert "reusable" not in manager._stops
        assert "reusable" not in manager._queues
        assert "reusable" not in manager._callback_gates

        manager.register_normalized_callback("reusable", lambda _record: restarted.set())
        manager.subscribe("reusable", (descriptor.key,))
        assert manager._workers["reusable"] is not old_worker
        assert manager._callback_gates["reusable"] is not None
        runner.publish(second)
        assert restarted.wait(1.0)
    finally:
        release_callback.set()
        clear_thread.join(timeout=1.0)
        manager.close()

def test_dispatch_rechecks_runner_epoch_after_waiting_for_callback_gate():
    import time

    descriptor, stale_record = _spot("979")
    runner = FakeSharedRunner((descriptor.key,))
    runner._run_generation = 1
    manager = SharedIndexRunnerLocalFeedManager(runner)
    manager.attach()
    received = []
    manager.register_normalized_callback("epoch-gate", received.append)
    manager.subscribe("epoch-gate", (descriptor.key,))

    epoch_checked = Event()
    generation_reads = []
    original_generation_reader = manager._runner_generation

    def observed_generation_reader():
        generation_reads.append(True)
        value = original_generation_reader()
        # First read occurs synchronously during publication enqueue. The
        # second read is the dispatch-time validation after gate admission.
        if len(generation_reads) >= 2:
            epoch_checked.set()
        return value

    manager._runner_generation = observed_generation_reader
    gate = manager._callback_gates["epoch-gate"]
    gate.acquire()
    try:
        # The envelope captures epoch 1, then the dispatch worker dequeues it
        # but cannot enter the callback gate yet.
        runner.publish(stale_record)
        deadline = time.monotonic() + 1.0
        while manager.snapshot()["queue_depth"] and time.monotonic() < deadline:
            time.sleep(0.001)
        assert manager.snapshot()["queue_depth"] == 0

        # Shared Runner restarts while dispatch is waiting at the gate. The
        # callback must compare the envelope to the NEW epoch after admission.
        runner._run_generation = 2
    finally:
        gate.release()

    try:
        assert epoch_checked.wait(1.0), "dispatch did not re-read runner epoch after gate admission"
        assert received == []
        assert manager.snapshot()["records_dispatched"] == 0
    finally:
        manager.close()

def test_repeated_publish_clear_reregister_keeps_off_as_callback_barrier():
    from threading import Thread
    import time

    descriptor, seed = _spot("978")
    runner = FakeSharedRunner((descriptor.key,))
    manager = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=64)
    manager.attach()

    publisher_stop = Event()
    publisher_started = Event()
    publish_errors = []

    def publish_continuously():
        timestamp = seed.timestamp_ns
        price = seed.ltp
        publisher_started.set()
        while not publisher_stop.is_set():
            timestamp += 1
            price += 0.01
            try:
                runner.publish(_spot("978", timestamp, price)[1])
            except Exception as exc:
                publish_errors.append(exc)
                return
            time.sleep(0.001)

    publisher = Thread(target=publish_continuously, daemon=True)
    total_callbacks = 0
    try:
        publisher.start()
        assert publisher_started.wait(1.0)

        for generation in range(6):
            callback_seen = Event()
            callback_records = []

            def callback(record, *, _generation=generation):
                nonlocal total_callbacks
                callback_records.append((_generation, record.timestamp_ns))
                total_callbacks += 1
                callback_seen.set()

            manager.register_normalized_callback("toggle-stress", callback)
            manager.subscribe("toggle-stress", (descriptor.key,))
            assert callback_seen.wait(1.0), f"consumer generation {generation} received no tick"

            # clear_consumer is the OFF barrier: after it returns, this
            # generation's callback must never be invoked again, even while
            # the shared publisher continues to produce records.
            manager.clear_consumer("toggle-stress")
            count_after_off = total_callbacks
            time.sleep(0.02)
            assert total_callbacks == count_after_off
            assert callback_records
            assert all(item[0] == generation for item in callback_records)

        assert publish_errors == []
        assert manager.snapshot()["consumer_count"] == 0
        assert manager.snapshot()["subscription_count"] == 0
    finally:
        publisher_stop.set()
        publisher.join(timeout=1.0)
        manager.close()

    assert not publisher.is_alive()
