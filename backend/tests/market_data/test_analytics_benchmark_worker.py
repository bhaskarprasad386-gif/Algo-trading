from __future__ import annotations

import pytest

from app.analytics.benchmark_worker import run_cpu_benchmark


def test_benchmark_worker_is_deterministic_for_same_seed():
    payload = {"iterations": 100, "seed": 7}
    assert run_cpu_benchmark(payload) == run_cpu_benchmark(payload)


@pytest.mark.parametrize("iterations", [True, 0, -1, 2_000_001, "100"])
def test_benchmark_worker_rejects_invalid_iteration_budget(iterations):
    with pytest.raises(ValueError, match="iterations"):
        run_cpu_benchmark({"iterations": iterations})


def test_benchmark_worker_rejects_boolean_seed():
    with pytest.raises(ValueError, match="seed"):
        run_cpu_benchmark({"iterations": 10, "seed": True})
