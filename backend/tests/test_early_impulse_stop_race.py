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



def test_runner_epoch_advance_at_commit_fence_cannot_mutate_signal_or_adapter_state(monkeypatch):
    from threading import RLock
    from types import SimpleNamespace

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        _generation_lock = RLock()
        _run_generation = 7
        state = _State()
        readiness_calls = 0

        def readiness_snapshot(self):
            self.readiness_calls += 1
            # Both readiness observations describe epoch 7, but the actual
            # runner generation advances immediately before the adapter's
            # commit fence is acquired.
            if self.readiness_calls == 2:
                self._run_generation = 8
            return {"enabled": True, "run_generation": 7}

    runner = _Runner()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed=object())
    adapter._epoch = 7
    adapter._roles = {"NSE:NSE:26000": "spot"}
    adapter._option_keys = ("NFO:NFO:old-ce", "NFO:NFO:old-pe")
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 26000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "ce_key": "NFO:NFO:old-ce", "pe_key": "NFO:NFO:old-pe",
        }
    }
    retained_feed = object()
    adapter.feed = retained_feed
    retained_quote = {"key": "NFO:NFO:old-ce", "oi": 100}
    retained_cumulative = {"oi": 100, "volume": 200}
    adapter._option_quotes["NFO:NFO:old-ce"] = retained_quote
    adapter._option_cumulative["NFO:NFO:old-ce"] = retained_cumulative
    processed = []
    adapter.signal_runner.on_tick = lambda *args, **kwargs: processed.append((args, kwargs))
    monkeypatch.setattr(adapter, "_record_latency", lambda *_args, **_kwargs: True)

    record = SimpleNamespace(
        instrument=SimpleNamespace(value="NSE:NSE:26000"),
        received_at_monotonic_ns=1,
        exchange_timestamp_ns=1,
    )
    adapter._process_record(record, callback_started_ns=2, generation=0)

    assert runner._run_generation == 8
    assert processed == []
    assert adapter.feed is retained_feed
    assert adapter._epoch == 7
    assert adapter._option_keys == ("NFO:NFO:old-ce", "NFO:NFO:old-pe")
    assert adapter._option_selection["NIFTY"]["underlying"] == "NIFTY"
    assert adapter._option_quotes["NFO:NFO:old-ce"] is retained_quote
    assert adapter._option_cumulative["NFO:NFO:old-ce"] is retained_cumulative



def test_option_universe_guard_and_runner_epoch_transition_have_no_lock_cycle():
    from threading import Event, RLock, Thread
    from types import SimpleNamespace

    runner_state_lock = RLock()
    runner_generation_lock = RLock()
    lifecycle_holds_state = Event()
    allow_lifecycle_epoch_update = Event()
    lifecycle_done = Event()
    guard_done = Event()

    ce_key, pe_key = "NFO:NFO:guard-ce", "NFO:NFO:guard-pe"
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

    class _Runner:
        _lock = runner_state_lock
        _generation_lock = runner_generation_lock
        _run_generation = 11

        def strategy_universe_snapshot(self):
            # Called while the adapter's option guard owns adapter._lock and
            # runner._lock. RLock permits this lock-consistent nested snapshot.
            return {
                "enabled": True,
                "initial_option_bootstrap_done": True,
                "run_generation": self._run_generation,
                "option_descriptors": (ce, pe),
                "latest_spots": {"NIFTY": {"price": 24000.0, "fresh": False}},
            }

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=object())
    adapter._option_keys = (ce_key, pe_key)
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 24000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "ce_key": ce_key, "pe_key": pe_key,
        }
    }
    record = SimpleNamespace(
        instrument=SimpleNamespace(value=ce_key), underlying="NIFTY",
        strike=24000.0, expiry="2026-12-03", expiry_type="WEEKLY",
        option_type="CE",
    )

    def runner_lifecycle_transition():
        # Shared Runner lifecycle's documented order is state lock followed
        # by the short generation fence. It never acquires adapter._lock.
        with runner_state_lock:
            lifecycle_holds_state.set()
            assert allow_lifecycle_epoch_update.wait(timeout=2.0)
            with runner_generation_lock:
                adapter.runner._run_generation = 12
        lifecycle_done.set()

    def option_guard():
        with adapter._current_option_universe_guard(record) as current:
            # The lifecycle transition may win the state lock first; in that
            # case this snapshot is taken after the epoch transition and is
            # still internally consistent. The guard must always terminate.
            assert isinstance(current, bool)
        guard_done.set()

    lifecycle = Thread(target=runner_lifecycle_transition, daemon=True)
    lifecycle.start()
    assert lifecycle_holds_state.wait(timeout=1.0)

    guard = Thread(target=option_guard, daemon=True)
    guard.start()
    # The guard is waiting for runner._lock while holding adapter._lock.
    allow_lifecycle_epoch_update.set()

    assert lifecycle_done.wait(timeout=1.0)
    assert guard_done.wait(timeout=1.0)
    lifecycle.join(timeout=1.0)
    guard.join(timeout=1.0)
    assert not lifecycle.is_alive()
    assert not guard.is_alive()
    assert adapter.runner._run_generation == 12


def test_early_impulse_auto_runtime_snapshot_waits_for_runtime_lock():
    from types import SimpleNamespace
    from app.scanner.early_impulse_auto_runtime import EarlyImpulseAutoRuntime

    runtime = EarlyImpulseAutoRuntime(SimpleNamespace(consumer_snapshot=lambda *_a, **_kw: {}))
    lock_held = threading.Event()
    release_lock = threading.Event()
    snapshot_done = threading.Event()
    captured = {}

    def hold_lock():
        with runtime._lock:
            lock_held.set()
            assert release_lock.wait(timeout=2.0)
            runtime._desired = False

    holder = threading.Thread(target=hold_lock, daemon=True)
    holder.start()
    assert lock_held.wait(timeout=1.0)

    def read_snapshot():
        captured["snapshot"] = runtime.snapshot()
        snapshot_done.set()

    reader = threading.Thread(target=read_snapshot, daemon=True)
    reader.start()
    assert not snapshot_done.wait(timeout=0.05)

    release_lock.set()
    assert snapshot_done.wait(timeout=1.0)
    holder.join(timeout=1.0)
    reader.join(timeout=1.0)
    assert captured["snapshot"]["desired_enabled"] is False
