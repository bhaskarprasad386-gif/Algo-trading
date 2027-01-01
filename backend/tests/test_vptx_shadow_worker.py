"""Bounded admission and explicit opt-in shadow worker regressions."""
import pytest
from app.scanner.vptx_shadow_worker import ShadowEvaluator


def test_shadow_worker_is_not_started_implicitly():
    worker = ShadowEvaluator(capacity=1)
    assert worker._thread is None
    assert worker.submit({"one_minute": [], "five_minute": []}, [])
    assert not worker.submit({"one_minute": [], "five_minute": []}, [])
    assert worker.dropped == 1


def test_shadow_worker_evaluates_without_alert_actions():
    worker = ShadowEvaluator(capacity=2)
    worker.start()
    try:
        assert worker.submit({"one_minute": [], "five_minute": []},
                             [{"pattern": "V_REVERSAL", "direction": "BUY"}])
        worker._queue.join()
        assert worker.processed == 1
        assert worker.latest["production_decision_changed"] is False
        assert worker.latest["comparisons"][0]["shadow_only"] is True
    finally:
        worker.stop()


def test_capacity_rejects_unbounded_configurations():
    with pytest.raises(ValueError):
        ShadowEvaluator(capacity=0)
    with pytest.raises(ValueError):
        ShadowEvaluator(capacity=1000)
