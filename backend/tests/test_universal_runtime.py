from __future__ import annotations

import pytest

from app.backtesting.universal_runtime import UniversalBacktestRuntime


class _FakeExecutor:
    def __init__(self):
        self.shutdown_calls = []
        self.closed = False

    def submit(self, function, *args, **kwargs):
        raise AssertionError("no job should be submitted in this lifecycle test")

    def snapshot(self):
        return {"status": "RUNNING", "isolation": "FAKE"}

    def shutdown(self, *, wait=True, cancel_futures=True):
        self.shutdown_calls.append((wait, cancel_futures))
        self.closed = True


def test_runtime_owns_manager_and_executor_lifecycle(tmp_path):
    executor = _FakeExecutor()
    runtime = UniversalBacktestRuntime(
        ledger_path=str(tmp_path / "universal.sqlite3"),
        executor=executor,
    )

    snapshot = runtime.snapshot()
    assert snapshot["enabled"] is True
    assert snapshot["executor"]["isolation"] == "FAKE"
    assert snapshot["manager"]["active_jobs"] == 0

    runtime.close()

    assert executor.closed is True
    assert executor.shutdown_calls == [(False, True)]
    assert runtime.snapshot()["enabled"] is False
    with pytest.raises(RuntimeError, match="manager is closed"):
        runtime.manager.submit(None, data_source=None, strategy=None)


def test_runtime_close_is_idempotent(tmp_path):
    executor = _FakeExecutor()
    runtime = UniversalBacktestRuntime(
        ledger_path=str(tmp_path / "universal.sqlite3"),
        executor=executor,
    )

    runtime.close()
    runtime.close()

    assert executor.shutdown_calls == [(False, True)]
