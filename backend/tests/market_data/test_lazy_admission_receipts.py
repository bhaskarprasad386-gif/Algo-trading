"""Scheduler-only receipt allocation and terminal race regressions."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Thread
from time import monotonic, sleep
import pytest
from app.market_data.shared_index_admission_continuation import AdmissionTicket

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
