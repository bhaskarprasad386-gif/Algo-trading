"""Deterministic adaptive pressure-policy regressions."""
from unittest.mock import mock_open

import pytest

from app.core import process_cpu_budget as budgets


def test_adaptive_budget_hysteresis_pressure_and_missing_telemetry(monkeypatch):
    clock = [0, 0]
    readings = [0.]
    monkeypatch.setattr(budgets, "monotonic_ns", lambda: clock[0])
    monkeypatch.setattr(budgets, "process_time_ns", lambda: clock[1])

    def pressure():
        value = readings[0]
        if isinstance(value, Exception):
            raise value
        return value

    budget = budgets.ProcessCPUBudget(.25, min_fraction=.05, pressure_reader=pressure)
    assert budget.fraction == .05
    for _ in range(2):
        assert budget.delay_seconds() == 0
        clock[0] += 1_000_000_000
    budget.delay_seconds()
    assert budget.fraction == pytest.approx(.10)
    # Rapid checks do not sample or cause another budget increase.
    for _ in range(100):
        budget.delay_seconds()
    assert budget.snapshot()["pressure_samples"] == 3
    for _ in range(30):
        clock[0] += 1_000_000_000
        budget.delay_seconds()
    assert budget.fraction == pytest.approx(.25)
    readings[0] = 5.
    clock[0] += 1_000_000_000
    budget.delay_seconds()
    assert budget.snapshot()["pressure_state"] == "HOLD"
    # Accrue real debt at old rate, then reduce the cap. Debt is not erased.
    clock[0] += 1_000_000_000
    clock[1] += 900_000_000
    readings[0] = 20.
    assert budget.delay_seconds() == .1
    assert budget.fraction == .05
    assert budget.snapshot()["cpu_debt_ns"] == 525_000_000
    readings[0] = OSError("unavailable")
    clock[0] += 1_000_000_000
    assert budget.delay_seconds() == .1
    assert budget.snapshot()["pressure_state"] == "UNAVAILABLE"
    assert budget.snapshot()["pressure_failures"] == 1
    assert budget.snapshot()["cpu_debt_ns"] == 475_000_000
    readings[0] = 0.
    for _ in range(3):
        clock[0] += 1_000_000_000
        budget.delay_seconds()
    assert budget.fraction == pytest.approx(.10)
    # Recovery changed the cap but did not grant credit or erase debt.
    assert budget.snapshot()["cpu_debt_ns"] == 325_000_000


@pytest.mark.parametrize("value", [True, .01, .26, float("nan"), float("inf"), "0.10"])
def test_adaptive_budget_rejects_unsafe_floor(value):
    with pytest.raises(ValueError):
        budgets.ProcessCPUBudget(.25, min_fraction=value)


@pytest.mark.parametrize("raw", [
    b"some avg10=nan avg60=0.00 total=1",
    b"some avg10=101 total=1",
    b"some avg10=1 avg10=2",
    b"full avg10=0.10",
    b"x" * 4097,
])
def test_pressure_reader_rejects_invalid_samples(monkeypatch, raw):
    monkeypatch.setattr("builtins.open", mock_open(read_data=raw))
    with pytest.raises(ValueError):
        budgets.read_linux_cpu_pressure()


def test_pressure_reader_parses_some_not_full(monkeypatch):
    monkeypatch.setattr("builtins.open", mock_open(
        read_data=b"some avg10=12.34 avg60=0.00 avg300=0.00 total=2\nfull avg10=0.00 total=0\n"))
    assert budgets.read_linux_cpu_pressure() == 12.34
