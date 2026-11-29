"""Operator OFF must fence an in-flight Early Impulse recovery."""
import threading

from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter


def test_operator_off_publishes_before_waiting_for_recovery_lifecycle_lock():
    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    adapter._desired_enabled = True
    adapter._roles = {"spot": "spot", "future": "future", "cross": "cross"}
    recovery_entered = threading.Event()
    allow_recovery_to_finish = threading.Event()
    recovery_done = threading.Event()
    stop_done = threading.Event()

    class _Feed:
        def stop(self):
            return None

    def start():
        recovery_entered.set()
        assert allow_recovery_to_finish.wait(timeout=2.0)
        adapter.feed = _Feed()
        return {"status": "RUNNING"}

    adapter._start = start

    def recover():
        try:
            adapter.recover(1)
        except RuntimeError:
            pass
        finally:
            recovery_done.set()

    recovery_thread = threading.Thread(target=recover)
    recovery_thread.start()
    assert recovery_entered.wait(timeout=1.0)

    stop_thread = threading.Thread(target=lambda: (adapter.stop(), stop_done.set()))
    stop_thread.start()

    # OFF is published through the independent event before stop waits for
    # lifecycle serialization, even while recovery's _start is blocked.
    deadline = threading.Event()
    for _ in range(100):
        if not adapter.snapshot()["desired_enabled"]:
            break
        deadline.wait(0.01)
    assert adapter.snapshot()["desired_enabled"] is False

    allow_recovery_to_finish.set()
    assert recovery_done.wait(timeout=2.0)
    assert stop_done.wait(timeout=2.0)
    recovery_thread.join(timeout=1.0)
    stop_thread.join(timeout=1.0)
    assert not recovery_thread.is_alive()
    assert not stop_thread.is_alive()
    assert adapter.feed is None
    assert adapter.snapshot()["desired_enabled"] is False



def test_operator_off_fence_is_published_while_adapter_state_lock_is_held():
    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    state_lock_held = threading.Event()
    release_state_lock = threading.Event()
    stop_returned = threading.Event()

    def hold_state_lock():
        with adapter._lock:
            state_lock_held.set()
            assert release_state_lock.wait(timeout=2.0)

    holder = threading.Thread(target=hold_state_lock)
    holder.start()
    assert state_lock_held.wait(timeout=1.0)

    stopper = threading.Thread(target=lambda: (adapter.stop(), stop_returned.set()))
    stopper.start()

    # OFF publication must not wait for the adapter state lock.
    assert adapter._off_requested.wait(timeout=1.0)
    assert not stop_returned.is_set()

    release_state_lock.set()
    holder.join(timeout=1.0)
    stopper.join(timeout=1.0)
    assert not holder.is_alive()
    assert not stopper.is_alive()
    assert stop_returned.is_set()
    assert adapter.snapshot()["desired_enabled"] is False
    assert adapter.snapshot()["off_requested"] is True



def test_stale_feed_callback_generation_cannot_reach_signal_processing():
    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    processed = []
    adapter._process_record = lambda record, started_ns, generation: processed.append(
        (record, generation)
    )

    stale_generation = adapter._callback_generation
    adapter._callback_generation += 1

    adapter._on_record_for_generation({"tick": "stale"}, stale_generation)

    assert processed == []


def test_operator_off_fence_rejects_callback_before_signal_processing():
    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    processed = []
    adapter._process_record = lambda record, started_ns, generation: processed.append(
        (record, generation)
    )
    generation = adapter._callback_generation

    adapter._off_requested.set()
    adapter._on_record_for_generation({"tick": "after-off"}, generation)

    assert processed == []


def test_option_universe_guard_uses_adapter_then_runner_lock_order():
    from threading import Event, RLock, Thread
    from types import SimpleNamespace

    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    runner_lock_entered = Event()
    guard_attempted = Event()

    class ObservedRunnerLock:
        def __init__(self):
            self._lock = RLock()

        def __enter__(self):
            runner_lock_entered.set()
            self._lock.acquire()
            return self

        def __exit__(self, *_exc):
            self._lock.release()

    ce_key = "NFO:NFO:CE-1"
    pe_key = "NFO:NFO:PE-1"
    ce = SimpleNamespace(
        key=SimpleNamespace(value=ce_key), underlying="NIFTY",
        strike=24000.0, expiry="2026-12-03", expiry_type="WEEKLY",
        option_type="CE",
    )
    pe = SimpleNamespace(
        key=SimpleNamespace(value=pe_key), underlying="NIFTY",
        strike=24000.0, expiry="2026-12-03", expiry_type="WEEKLY",
        option_type="PE",
    )
    runner = SimpleNamespace(
        _lock=ObservedRunnerLock(),
        strategy_universe_snapshot=lambda: {
            "enabled": True,
            "initial_option_bootstrap_done": True,
            "option_descriptors": (ce, pe),
            # A stale spot avoids testing ATM selection; this test is about
            # lock ordering while validating the already-selected pair.
            "latest_spots": {"NIFTY": {"price": 24000.0, "fresh": False}},
        },
    )
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed=object())
    adapter._option_keys = (ce_key, pe_key)
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 24000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "ce_key": ce_key, "pe_key": pe_key,
        }
    }
    record = SimpleNamespace(
        instrument=SimpleNamespace(value=ce_key),
        underlying="NIFTY", strike=24000.0, expiry="2026-12-03",
        expiry_type="WEEKLY", option_type="CE",
    )
    outcome = []
    finished = Event()

    def validate():
        guard_attempted.set()
        with adapter._current_option_universe_guard(record) as current:
            outcome.append(current)
        finished.set()

    # Model another adapter lifecycle path that already owns adapter._lock.
    # The option guard must wait here rather than acquiring runner._lock first.
    with adapter._lock:
        worker = Thread(target=validate, daemon=True)
        worker.start()
        assert guard_attempted.wait(1.0)
        assert not runner_lock_entered.wait(0.1)

    assert finished.wait(1.0)
    worker.join(timeout=1.0)
    assert not worker.is_alive()
    assert outcome == [True]
