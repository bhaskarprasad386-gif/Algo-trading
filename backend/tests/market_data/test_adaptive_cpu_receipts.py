"""Deterministic pressure-policy and lazy receipt concurrency regressions."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Thread
from time import monotonic, sleep
from unittest.mock import mock_open

import pytest

from app.core import process_cpu_budget as budgets
from app.market_data.shared_index_admission_continuation import AdmissionTicket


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


def test_lazy_receipts_allocate_no_wait_event_for_scheduler_only_path(monkeypatch):
    import app.market_data.shared_index_admission_continuation as receipts
    monkeypatch.setattr(receipts, "Event", lambda: pytest.fail("scheduler path allocated wait event"))
    seen = []
    ticket = AdmissionTicket()
    ticket._notify_when_done(lambda: seen.append(ticket.result()))
    notification = ticket._settle()
    assert ticket.done() and ticket.result() == (True, None) and not seen
    notification()
    assert seen == [(True, None)]
    with pytest.raises(RuntimeError, match="already terminal"):
        ticket._settle()


def test_lazy_receipt_timeout_then_multiple_waiters_receive_one_terminal_result():
    ticket = AdmissionTicket()
    with pytest.raises(TimeoutError):
        ticket.result(timeout=0)
    gate = Barrier(5)
    def wait():
        gate.wait()
        return ticket.result(timeout=2)
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(wait) for _ in range(4)]
        gate.wait()
        ticket._resolve()
        assert [future.result() for future in futures] == [(True, None)] * 4
    assert ticket._waiter is None
    assert ticket.result(timeout=0) == (True, None)


def test_receipt_concurrent_registration_and_settlement_exactly_once():
    for failed in (False, True):
        for _ in range(100):
            ticket = AdmissionTicket()
            error = RuntimeError("fenced") if failed else None
            gate = Barrier(2)
            seen = []
            def notify():
                seen.append(ticket.done())
            def register():
                gate.wait()
                ticket._notify_when_done(notify)
            thread = Thread(target=register)
            thread.start()
            gate.wait()
            ticket._resolve(error)
            thread.join(2)
            assert not thread.is_alive() and seen == [True]
            if failed:
                with pytest.raises(RuntimeError, match="fenced"):
                    ticket.result()
            else:
                assert ticket.result() == (True, None)


def test_lazy_receipt_waiting_caller_awakes_on_failure():
    ticket = AdmissionTicket()
    seen = []
    entered = Event()
    def wait():
        entered.set()
        try:
            ticket.result(timeout=2)
        except RuntimeError as exc:
            seen.append(str(exc))
    thread = Thread(target=wait)
    thread.start()
    assert entered.wait(1)
    end = monotonic() + 1
    while ticket._waiter is None and monotonic() < end:
        sleep(.001)
    assert ticket._waiter is not None
    ticket._resolve(RuntimeError("recorder fenced"))
    thread.join(2)
    assert seen == ["recorder fenced"] and not thread.is_alive()
