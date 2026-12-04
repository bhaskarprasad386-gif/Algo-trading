from __future__ import annotations

from time import monotonic, sleep

import pytest

from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool


def _slow_process_value(value: str, delay: float = 0.4) -> str:
    from time import sleep as process_sleep

    process_sleep(delay)
    return value


def test_nonblocking_shutdown_cancels_queued_but_does_not_claim_to_kill_running_job():
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=2)
    running = pool.submit(_slow_process_value, "running")
    assert running is not None

    deadline = monotonic() + 3.0
    while not running.running() and monotonic() < deadline:
        sleep(0.005)
    assert running.running(), "first process job did not enter RUNNING state"

    queued = pool.submit(_slow_process_value, "queued", 0.01)
    assert queued is not None
    assert pool.wait_for_idle(timeout_seconds=0.01) is False

    pool.shutdown(wait=False, cancel_futures=True)

    assert pool.snapshot()["status"] == "CLOSED"
    assert queued.cancelled()
    # A running process cannot be safely force-killed by this API. It is
    # allowed to finish while the caller's shutdown path remains non-blocking.
    assert running.result(timeout=3.0) == "running"
    assert pool.wait_for_idle(timeout_seconds=2.0) is True
    with pytest.raises(RuntimeError, match="closed"):
        pool.submit(_slow_process_value, "after-close", 0.0)
