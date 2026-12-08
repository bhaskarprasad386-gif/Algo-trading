"""Key retention, ACK-only handoff, and lane generation fences."""
from collections import defaultdict
from dataclasses import replace
from threading import Event, current_thread
from time import monotonic, sleep, time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_admission_continuation import AdmissionTicket, DeferredAdmission
from app.market_data.shared_index_event_transport import SharedIndexEventTransport
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState


def _wait(predicate, timeout=3):
    end = monotonic() + timeout
    while monotonic() < end:
        if predicate():
            return
        sleep(.005)
    assert predicate(), "condition did not become true"


def _record(key, seq=1, *, session="process:3:0:1", kind=InstrumentType.OPTION):
    # Intentionally old data: durable handoff must not introduce age rejection.
    return MarketDataRecord(
        InstrumentKey("NFO", "NFO", key), key, kind,
        time_ns() - 600_000_000_000 + seq,
        ltp=100 + seq, underlying="NIFTY", strike=100,
        option_type=OptionType.CALL if kind == InstrumentType.OPTION else None,
        provider_session_id=session, provider_sequence_number=seq,
    )


def _pipeline(*, callback=None, stall=15., limit=3):
    tickets = defaultdict(list)
    published, observed = [], []

    def submit(record):
        ticket = AdmissionTicket()
        tickets[record.symbol].append(ticket)
        return ticket

    def forbidden(_record):
        raise AssertionError("lane worker used blocking admission")

    state = SharedIndexMarketDataState(
        admit=forbidden, submit_admission=submit,
        publish=lambda record: published.append((record.symbol, record.ltp, current_thread().name)),
    )

    def handle(event):
        result = state.begin_record(event.record)
        if not isinstance(result, DeferredAdmission):
            return result

        def resume(fence):
            accepted = result.resume(fence)
            if state.durable_admission_failed():
                raise RuntimeError("durable admission fault")
            if accepted and callback is not None:
                callback(event)
            return accepted

        return DeferredAdmission(result.ticket, resume)

    transport = SharedIndexEventTransport(
        handle, capacity_per_lane=16, partitions_per_lane=1, keyed_dispatch=True,
        continuation_limits={"spot": 1, "options": limit, "futures": 1},
        handler_stall_seconds=stall,
        on_sequence_observation=lambda key, _session, seq, *_: observed.append((key.token, seq)),
    )
    return state, transport, tickets, published, observed


def _resolve_all(tickets):
    for group in list(tickets.values()):
        for ticket in list(group):
            if not ticket.done():
                ticket._resolve()


def test_one_worker_retains_keys_across_ack_and_callbacks_with_bounded_active_budget():
    callback_entered, release = Event(), Event()

    def callback(event):
        if event.record.symbol == "A" and event.record.ltp == 101:
            callback_entered.set()
            assert release.wait(3)

    state, transport, tickets, published, observed = _pipeline(callback=callback)
    transport.start()
    try:
        for record in [_record("A"), _record("A", 2), _record("B"), _record("C"), _record("D")]:
            assert transport.enqueue(record)
        _wait(lambda: all(tickets[key] for key in ("A", "B", "C")))
        assert len(tickets["A"]) == 1 and not tickets["D"]
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["workers"] == 1 and lane["active_keys"] == 3
        assert lane["deferred_highwater"] == lane["active_key_capacity"] == 3
        assert state.snapshot()["accepted_ticks"] == 0 and not observed and not published
        # A later independent key can publish first; a single key cannot reorder.
        tickets["B"][0]._resolve()
        _wait(lambda: tickets["D"] and len(published) == 1)
        assert published[0][:2] == ("B", 101)
        tickets["A"][0]._resolve()
        assert callback_entered.wait(2)
        assert len(tickets["A"]) == 1
        assert ("A", 1) not in observed
        release.set()
        _wait(lambda: len(tickets["A"]) == 2)
        tickets["A"][1]._resolve()
        tickets["C"][0]._resolve()
        tickets["D"][0]._resolve()
        _wait(lambda: len(observed) == 5)
        assert [seq for key, seq in observed if key == "A"] == [1, 2]
        assert all(name.startswith("shared-index-events-options-") for _, _, name in published)
        assert state.snapshot()["durable_admitted_ticks"] == 5
        _wait(lambda: transport.snapshot()["lanes"]["options"]["in_flight"] == 0)
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["deferred_admissions"] == lane["deferred_resumed"] == 5
        assert lane["deferred_fenced"] == lane["local_delivery_loss_events"] == 0
    finally:
        release.set()
        _resolve_all(tickets)
        assert transport.stop(timeout=3, drain=False)


def test_recovery_waits_for_receipt_and_suppresses_old_generation_publication():
    state, transport, tickets, published, observed = _pipeline(stall=.03)
    transport.start()
    try:
        assert transport.enqueue(_record("A"))
        _wait(lambda: tickets["A"])
        _wait(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_HANDLER_STALL")
        old_generation = transport.snapshot()["lanes"]["options"]["lane_generation"]
        assert transport.recover_lane("options", timeout=.02)["status"] == "PENDING_OLD_WORKERS"
        # A pending options admission does not occupy the futures worker.
        assert transport.enqueue(_record("F", kind=InstrumentType.FUTURE))
        _wait(lambda: tickets["F"])
        tickets["F"][0]._resolve()
        _wait(lambda: published and published[0][0] == "F")
        assert transport.snapshot()["lanes"]["options"]["lane_generation"] == old_generation
        assert not transport.enqueue(_record("A", 2))
        tickets["A"][0]._resolve()
        _wait(lambda: transport.snapshot()["lanes"]["options"]["in_flight"] == 0)
        assert transport.recover_lane("options", timeout=1)["status"] == "RECOVERED"
        assert transport.snapshot()["lanes"]["options"]["lane_generation"] == old_generation + 1
        assert not any(key == "A" for key, *_ in published)
        assert not any(key == "A" for key, *_ in observed)
        assert state.snapshot()["journaled_not_live_published_by_reason"]["lane_recovering"] == 1
        assert transport.enqueue(_record("A", 3))
        _wait(lambda: len(tickets["A"]) == 2)
        tickets["A"][1]._resolve()
        _wait(lambda: ("A", 3) in observed)
    finally:
        _resolve_all(tickets)
        assert transport.stop(timeout=3, drain=False)


def test_provider_epoch_change_between_submit_and_ack_revalidates_before_publication():
    state, transport, tickets, published, observed = _pipeline()
    transport.start()
    try:
        old = _record("A")
        assert transport.enqueue(old)
        _wait(lambda: tickets["A"])
        assert transport.enqueue(_record("A", 2, session="process:3:0:2"))
        tickets["A"][0]._resolve()
        _wait(lambda: len(tickets["A"]) == 2)
        assert not published and not observed
        assert state.snapshot()["journaled_not_live_published_by_reason"]["provider_epoch_retired"] == 1
        tickets["A"][1]._resolve()
        _wait(lambda: len(published) == 1)
        assert published[0][:2] == ("A", 102)
        assert transport.snapshot()["lanes"]["options"]["stale_epoch_rejected"] == 1
    finally:
        _resolve_all(tickets)
        assert transport.stop(timeout=3, drain=False)


def test_state_revalidates_retired_keys_and_rejects_duplicates_before_submit():
    state, transport, tickets, published, observed = _pipeline()
    transport.start()
    try:
        rec = _record("A")
        state.retain_instruments([rec.instrument])
        assert transport.enqueue(rec)
        _wait(lambda: tickets["A"])
        state.retain_instruments([])
        tickets["A"][0]._resolve()
        _wait(lambda: transport.snapshot()["lanes"]["options"]["in_flight"] == 0)
        assert not published and not observed
        assert state.snapshot()["journaled_not_live_published_by_reason"]["retired_instrument"] == 1
        state.retain_instruments([rec.instrument])
        # Direct state preflight isolates exact timestamp/source duplicate behavior.
        second = state.begin_record(rec)
        assert isinstance(second, DeferredAdmission)
        second.ticket._resolve()
        assert second.resume(None)
        assert state.begin_record(rec) is False
        assert len(tickets["A"]) == 2
        assert state.begin_record(replace(rec, timestamp_ns=time_ns()+2_000_000_000)) is False
        assert len(tickets["A"]) == 2
    finally:
        _resolve_all(tickets)
        assert transport.stop(timeout=3, drain=False)


def test_off_timeout_retains_pending_receipt_and_prevents_overlapping_start():
    state, transport, tickets, published, _ = _pipeline()
    transport.start()
    try:
        assert transport.enqueue(_record("A"))
        _wait(lambda: tickets["A"])
        assert not transport.stop(timeout=.02, drain=False)
        with pytest.raises(RuntimeError, match="previous worker"):
            transport.start()
        tickets["A"][0]._resolve()
        assert transport.stop(timeout=3, drain=False)
        assert state.snapshot()["accepted_ticks"] == 1 and len(published) == 1
        transport.start()
        assert transport.snapshot()["lanes"]["options"]["lane_generation"] == 2
    finally:
        _resolve_all(tickets)
        assert transport.stop(timeout=3, drain=False)


def test_async_receipt_error_fences_lane_and_never_publishes():
    state, transport, tickets, published, observed = _pipeline()
    transport.start()
    try:
        assert transport.enqueue(_record("A"))
        _wait(lambda: tickets["A"])
        tickets["A"][0]._resolve(RuntimeError("recorder crash"))
        _wait(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_HANDLER")
        assert state.durable_admission_failed() and not published and not observed
        assert not transport.enqueue(_record("B"))
        assert transport.snapshot()["lanes"]["options"]["handler_errors"] == 1
    finally:
        _resolve_all(tickets)
        assert transport.stop(timeout=3, drain=False)


def test_continuation_configuration_bounds_and_duplicate_scheduler_rejected():
    with pytest.raises(ValueError, match="keyed dispatch"):
        SharedIndexEventTransport(lambda _: None, continuation_limits={"spot": 4, "options": 12, "futures": 4})
    with pytest.raises(ValueError, match="128"):
        SharedIndexEventTransport(lambda _: None, keyed_dispatch=True,
                                  continuation_limits={"spot": 4, "options": 129, "futures": 4})
    ticket = AdmissionTicket()
    wake = []
    ticket._notify_when_done(lambda: wake.append(True))
    with pytest.raises(RuntimeError, match="already has"):
        ticket._notify_when_done(lambda: None)
    ticket._resolve()
    assert wake == [True] and ticket.result(0) == (True, None)
    with pytest.raises(RuntimeError, match="terminal"):
        ticket._resolve()
