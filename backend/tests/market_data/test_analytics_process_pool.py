import os
from time import monotonic, sleep

import pytest

from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub


def _process_identity(value):
    return os.getpid(), value


def _slow_process_identity(value):
    sleep(0.25)
    return os.getpid(), value


def test_analytics_pool_executes_cpu_work_in_separate_process():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        future = pool.submit(_process_identity, "model-iv")
        assert future is not None
        process_id, value = future.result(timeout=5.0)
        assert process_id != os.getpid()
        assert value == "model-iv"
        state = pool.snapshot()
        assert state["isolation"] == "PROCESS"
        assert state["submitted"] == 1
        assert state["completed"] == 1
        assert state["in_flight"] == 0
        assert state["last_completion_latency_ns"] > 0
        assert state["max_completion_latency_ns"] >= state["last_completion_latency_ns"]
        assert state["average_completion_latency_ns"] > 0
    finally:
        pool.shutdown()


def test_analytics_pool_rejects_submission_when_bounded_capacity_is_full():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        first = pool.submit(_slow_process_identity, "first")
        assert first is not None
        second = pool.submit(_process_identity, "second")
        assert second is None
        assert pool.snapshot()["rejected"] == 1
        assert first.result(timeout=5.0)[1] == "first"
    finally:
        pool.shutdown()


def test_shared_consumer_can_opt_into_process_isolated_analytics_lane():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub(default_capacity=2, analytics_executor=pool)
    try:
        hub.register("model-iv", _process_identity, process_isolated=True)
        hub.start()
        assert hub.publish({"observation": "nifty"}) == {"model-iv": True}
        deadline = monotonic() + 5.0
        while monotonic() < deadline:
            state = hub.snapshot()["consumers"]["model-iv"]
            if state["processed"] == 1:
                break
            sleep(0.01)
        state = hub.snapshot()["consumers"]["model-iv"]
        assert state["processed"] == 1, f"last_error={state['last_error']!r}; state={state!r}"
        assert state["process_isolated"] is True
        assert state["status"] == "RUNNING"
        assert hub.snapshot()["analytics_executor"]["completed"] == 1
    finally:
        assert hub.stop(timeout=2.0, drain=False)
        pool.shutdown()


def test_process_isolation_requires_explicit_executor_and_opt_in():
    hub = SharedIndexConsumerHub()
    with pytest.raises(ValueError, match="requires analytics_executor"):
        hub.register("unconfigured", _process_identity, process_isolated=True)
    hub.register("ordinary", _process_identity)
    assert hub.snapshot()["consumers"]["ordinary"]["process_isolated"] is False



def test_analytics_pool_distinguishes_closed_from_saturated_admission():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    pool.shutdown()
    with pytest.raises(RuntimeError, match="process pool is closed"):
        pool.submit(_process_identity, "after-shutdown")
    state = pool.snapshot()
    assert state["status"] == "CLOSED"
    assert state["rejected"] == 1



def test_process_isolated_analytics_never_blocks_market_data_publish():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub(default_capacity=2, analytics_executor=pool)
    try:
        hub.register("heavy-greeks", _slow_process_identity, process_isolated=True)
        hub.start()

        started = monotonic()
        accepted = hub.publish({"instrument": "NIFTY", "sequence": 1})
        publish_elapsed = monotonic() - started

        assert accepted == {"heavy-greeks": True}
        # Publication only enqueues; the process worker may take much longer.
        assert publish_elapsed < 0.1

        deadline = monotonic() + 5.0
        while monotonic() < deadline:
            state = hub.snapshot()["consumers"]["heavy-greeks"]
            if state["processed"] == 1:
                break
            sleep(0.01)
        state = hub.snapshot()["consumers"]["heavy-greeks"]
        assert state["processed"] == 1, f"last_error={state['last_error']!r}; state={state!r}"
        assert pool.snapshot()["completed"] == 1
    finally:
        assert hub.stop(timeout=2.0, drain=False)
        pool.shutdown()



def test_consumer_hub_accepts_executor_configuration_only_before_start():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub()
    try:
        hub.configure_analytics_executor(pool)
        hub.register("isolated", _process_identity, process_isolated=True)
        hub.start()
        with pytest.raises(RuntimeError, match="before the consumer hub starts"):
            hub.configure_analytics_executor(None)
    finally:
        assert hub.stop(timeout=1.0, drain=False)
        pool.shutdown()

def test_analytics_pool_wait_for_idle_is_bounded_and_reports_completion():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        future = pool.submit(_slow_process_identity, "drain")
        assert future is not None
        started = monotonic()
        assert pool.wait_for_idle(timeout_seconds=0.01) is False
        assert monotonic() - started < 0.2
        assert future.result(timeout=5.0)[1] == "drain"
        assert pool.wait_for_idle(timeout_seconds=0.5) is True
    finally:
        pool.shutdown()


@pytest.mark.parametrize("timeout", [-1, float("inf"), float("nan"), True])
def test_analytics_pool_wait_for_idle_rejects_invalid_timeout(timeout):
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        with pytest.raises(ValueError, match="finite non-negative"):
            pool.wait_for_idle(timeout_seconds=timeout)
    finally:
        pool.shutdown()

def test_process_isolated_consumer_rejects_unpickleable_callback_at_registration():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub(analytics_executor=pool)
    try:
        with pytest.raises(ValueError, match="callback must be pickleable"):
            hub.register("closure", lambda record: record, process_isolated=True)
        assert hub.snapshot()["consumer_count"] == 0
    finally:
        pool.shutdown()



def _prepare_process_payload(record):
    return record["payload"]


def test_isolated_consumer_prepares_in_parent_and_hands_result_back():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub(default_capacity=2, analytics_executor=pool)
    received = []
    try:
        hub.register(
            "paired-model-iv",
            _process_identity,
            process_isolated=True,
            prepare_callback=_prepare_process_payload,
            result_callback=received.append,
        )
        hub.start()
        assert hub.publish({"payload": "option-plus-spot"}) == {"paired-model-iv": True}
        deadline = monotonic() + 5.0
        while monotonic() < deadline and not received:
            sleep(0.01)
        assert len(received) == 1
        process_id, value = received[0]
        assert process_id != os.getpid()
        assert value == "option-plus-spot"
        state = hub.snapshot()["consumers"]["paired-model-iv"]
        assert state["processed"] == 1
        assert state["status"] == "RUNNING"
    finally:
        assert hub.stop(timeout=2.0, drain=False)
        pool.shutdown()


def test_isolated_consumer_can_prepare_without_submitting_when_pair_missing():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub(default_capacity=2, analytics_executor=pool)
    try:
        hub.register(
            "wait-for-spot",
            _process_identity,
            process_isolated=True,
            prepare_callback=lambda _record: None,
        )
        hub.start()
        assert hub.publish({"kind": "option-without-spot"}) == {"wait-for-spot": True}
        deadline = monotonic() + 2.0
        while monotonic() < deadline:
            state = hub.snapshot()["consumers"]["wait-for-spot"]
            if state["processed"] == 1:
                break
            sleep(0.01)
        assert state["processed"] == 1
        assert pool.snapshot()["submitted"] == 0
    finally:
        assert hub.stop(timeout=2.0, drain=False)
        pool.shutdown()


def _raise_in_analytics_process(value):
    raise ValueError(f"analytics input rejected: {value}")


def test_failed_process_job_releases_bounded_admission_slot_for_next_job():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    try:
        failed = pool.submit(_raise_in_analytics_process, "bad-input")
        assert failed is not None
        with pytest.raises(ValueError, match="analytics input rejected"):
            failed.result(timeout=5.0)

        assert pool.wait_for_idle(timeout_seconds=2.0) is True
        state = pool.snapshot()
        assert state["failed"] == 1
        assert state["in_flight"] == 0

        recovered = pool.submit(_process_identity, "next-job")
        assert recovered is not None
        assert recovered.result(timeout=5.0)[1] == "next-job"
        assert pool.wait_for_idle(timeout_seconds=2.0) is True
        assert pool.snapshot()["completed"] == 1
    finally:
        pool.shutdown()
