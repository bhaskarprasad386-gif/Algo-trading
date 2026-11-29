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

    # OFF is published under the state lock before stop waits for lifecycle
    # serialization, even while recovery's _start is blocked.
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
