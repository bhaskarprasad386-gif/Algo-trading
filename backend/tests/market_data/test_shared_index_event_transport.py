from dataclasses import replace
from threading import Barrier, Event, Thread
from time import time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_event_transport import SharedIndexEventTransport, TransportAdmission


def _record(token, kind, sequence, *, session="process:3:0:1"):
    instrument = InstrumentKey("NSE" if kind == InstrumentType.INDEX else "NFO",
                               "NSE" if kind == InstrumentType.INDEX else "NFO",
                               str(token))
    return MarketDataRecord(
        instrument=instrument,
        symbol=f"{kind.value}-{token}",
        instrument_type=kind,
        timestamp_ns=time_ns() + sequence,
        provider_session_id=session,
        provider_sequence_number=None if kind == InstrumentType.INDEX else sequence,
        ltp=100.0,
        underlying="NIFTY",
        strike=100.0 if kind == InstrumentType.OPTION else None,
        option_type=OptionType.CALL if kind == InstrumentType.OPTION else None,
    )


def _wait(predicate, timeout=2.0):
    from time import monotonic, sleep
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(0.005)
    return bool(predicate())


def test_same_instrument_events_are_processed_in_provider_order():
    seen = []
    transport = SharedIndexEventTransport(
        lambda event: seen.append(event.record.timestamp_ns),
        capacity_per_lane=128,
        partitions_per_lane=4,
    )
    transport.start()
    try:
        for sequence in range(1, 21):
            assert transport.enqueue(_record("NIFTY-SPOT", InstrumentType.INDEX, sequence))
        assert _wait(lambda: len(seen) == 20)
        assert seen == sorted(seen)
    finally:
        assert transport.stop(timeout=2.0)


def test_spot_backpressure_does_not_block_futures_lane():
    spot_entered, release_spot, futures_done = Event(), Event(), Event()

    def handler(event):
        if event.lane == "spot":
            spot_entered.set()
            release_spot.wait(2.0)
        else:
            futures_done.set()

    transport = SharedIndexEventTransport(handler, capacity_per_lane=8, partitions_per_lane=2)
    transport.start()
    try:
        assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 1))
        assert spot_entered.wait(1.0)
        assert transport.enqueue(_record("FUT", InstrumentType.FUTURE, 1))
        assert futures_done.wait(1.0)
    finally:
        release_spot.set()
        assert transport.stop(timeout=2.0)


@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_new_socket_generation_fences_queued_old_generation_events(keyed_dispatch):
    entered, release, seen = Event(), Event(), []
    def handler(event):
        if event.record.symbol == "BLOCK":
            entered.set()
            release.wait(2.0)
        else:
            seen.append(event.record.symbol)

    transport = SharedIndexEventTransport(handler, keyed_dispatch=keyed_dispatch, capacity_per_lane=8, partitions_per_lane=1)
    transport.start()
    try:
        blocker = _record("SAME", InstrumentType.INDEX, 1, session="process:3:0:1")
        blocker = MarketDataRecord(**{**blocker.__dict__, "symbol": "BLOCK"})
        assert transport.enqueue(blocker)
        assert entered.wait(1.0)
        assert transport.enqueue(_record("SAME", InstrumentType.INDEX, 2, session="process:3:0:1"))
        assert transport.enqueue(_record("SAME", InstrumentType.INDEX, 3, session="process:3:0:2"))
        release.set()
        assert _wait(lambda: seen == ["index-SAME"])
        snapshot = transport.snapshot()["lanes"]["spot"]
        assert snapshot["stale_epoch_rejected"] == 1
    finally:
        release.set()
        assert transport.stop(timeout=2.0)


@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_lane_saturation_rejects_new_callbacks_without_discarding_accepted_fifo(keyed_dispatch):
    entered, release, seen = Event(), Event(), []
    def handler(event):
        if event.record.instrument.token == "S1":
            entered.set()
            release.wait(2.0)
        seen.append(event.record.instrument.token)

    transport = SharedIndexEventTransport(handler, keyed_dispatch=keyed_dispatch,
                                          capacity_per_lane=1, partitions_per_lane=1)
    transport.start()
    try:
        assert transport.enqueue(_record("S1", InstrumentType.INDEX, 1))
        assert entered.wait(1.0)
        assert transport.enqueue(_record("S2", InstrumentType.INDEX, 2))
        assert transport.enqueue(_record("S3", InstrumentType.INDEX, 3)) is False
        assert transport.enqueue(_record("S4", InstrumentType.INDEX, 4)) is False
        lane = transport.snapshot()["lanes"]["spot"]
        assert lane["status"] != "DEGRADED_OVERFLOW"
        assert lane["overflow_events"] == 2
        assert lane["overflow_rejected"] == 2
        release.set()
        assert _wait(lambda: seen == ["S1", "S2"])
        assert transport.enqueue(_record("S5", InstrumentType.INDEX, 5))
        assert _wait(lambda: seen == ["S1", "S2", "S5"])
    finally:
        release.set()
        assert transport.stop(timeout=2.0)
    assert transport.snapshot()["lanes"]["spot"]["overflow_discarded"] == 0


def test_transport_strips_undefined_index_sequence_metadata_before_journaling():
    seen = []
    transport = SharedIndexEventTransport(seen.append, capacity_per_lane=8, partitions_per_lane=2)
    transport.start()
    try:
        malformed_index_record = replace(
            _record("NIFTY-INDEX", InstrumentType.INDEX, 1),
            provider_sequence_number=987654,
        )
        assert transport.enqueue(malformed_index_record)
        assert _wait(lambda: len(seen) == 1)
        event = seen[0]
        assert event.provider_sequence_number is None
        assert event.record.provider_sequence_number is None
        latest = transport.snapshot()["provider_sequence_integrity"]["latest_by_instrument"]
        assert latest["NSE:NSE:NIFTY-INDEX"]["status"] == "GAP_UNVERIFIABLE"
    finally:
        assert transport.stop(timeout=2.0)


def test_provider_identity_is_preserved_in_event_envelope():
    seen = []
    transport = SharedIndexEventTransport(seen.append, capacity_per_lane=8, partitions_per_lane=2)
    transport.start()
    try:
        record = _record("123", InstrumentType.OPTION, 77, session="process:3:1:9")
        assert transport.enqueue(record)
        assert _wait(lambda: len(seen) == 1)
        event = seen[0]
        assert event.provider_session_id == "process:3:1:9"
        assert event.provider_sequence_number == 77
        assert event.feed_epoch == "process:3:1:9"
        assert event.event_id == "process:3:1:9:NFO:NFO:123:77"
        assert event.lane == "options"
        assert event.schema_version == 1
    finally:
        assert transport.stop(timeout=2.0)


def test_sequence_less_events_without_receive_clock_get_unique_ingress_identity():
    seen = []
    transport = SharedIndexEventTransport(seen.append, capacity_per_lane=8, partitions_per_lane=1)
    transport.start()
    try:
        record = replace(
            _record("NO-SEQUENCE", InstrumentType.OPTION, 1),
            provider_sequence_number=None,
            received_at_wall_ns=None,
            received_at_monotonic_ns=None,
        )
        assert transport.enqueue(record)
        assert transport.enqueue(record)
        assert _wait(lambda: len(seen) == 2)
        assert seen[0].schema_version == seen[1].schema_version == 1
        assert seen[0].event_id != seen[1].event_id
        assert seen[0].event_id.endswith(":receive:" + str(seen[0].enqueued_at_ns))
        assert seen[1].event_id.endswith(":receive:" + str(seen[1].enqueued_at_ns))
    finally:
        assert transport.stop(timeout=2.0)


def test_duplicate_and_out_of_order_provider_sequences_are_rejected_before_dispatch():
    seen = []
    transport = SharedIndexEventTransport(
        lambda event: seen.append(event.provider_sequence_number),
        capacity_per_lane=16,
        partitions_per_lane=2,
    )
    transport.start()
    try:
        assert transport.enqueue(_record("OPT-SEQ", InstrumentType.OPTION, 10))
        assert transport.enqueue(_record("OPT-SEQ", InstrumentType.OPTION, 11))
        assert transport.enqueue(_record("OPT-SEQ", InstrumentType.OPTION, 11)) is False
        assert transport.enqueue(_record("OPT-SEQ", InstrumentType.OPTION, 9)) is False
        assert transport.enqueue(_record("OPT-SEQ", InstrumentType.OPTION, 12))
        assert _wait(lambda: len(seen) == 3)
        assert seen == [10, 11, 12]
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["accepted"] == 3
        assert lane["provider_sequence_duplicate_rejected"] == 1
        assert lane["provider_sequence_out_of_order_rejected"] == 1
    finally:
        assert transport.stop(timeout=2.0)


def test_provider_sequence_gap_is_dispatched_to_nonblocking_recovery_callback():
    seen = []
    gaps = []
    transport = SharedIndexEventTransport(
        lambda event: seen.append(event.provider_sequence_number),
        capacity_per_lane=16,
        partitions_per_lane=2,
        on_sequence_gap=lambda key, **details: gaps.append((key.value, details)),
    )
    transport.start()
    try:
        assert transport.enqueue(_record("OPT-GAP", InstrumentType.OPTION, 10))
        assert transport.enqueue(_record("OPT-GAP", InstrumentType.OPTION, 13))
        assert _wait(lambda: len(seen) == 2 and len(gaps) == 1)
        key, details = gaps[0]
        assert key == "NFO:NFO:OPT-GAP"
        assert details == {
            "session_id": "process:3:0:1",
            "previous_sequence": 10,
            "current_sequence": 13,
        }
        assert transport.snapshot()["provider_sequence_integrity"]["missing_sequence_count"] == 2
    finally:
        assert transport.stop(timeout=2.0)


@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_timed_out_drain_cannot_start_duplicate_workers(keyed_dispatch):
    entered, release = Event(), Event()
    def handler(_event):
        entered.set()
        release.wait(2.0)

    transport = SharedIndexEventTransport(handler, keyed_dispatch=keyed_dispatch, capacity_per_lane=4, partitions_per_lane=1)
    transport.start()
    assert transport.enqueue(_record("SLOW", InstrumentType.INDEX, 1))
    assert entered.wait(1.0)
    assert transport.stop(timeout=0.01, drain=True) is False
    try:
        transport.start()
        assert False, "restart must be rejected while previous worker is still alive"
    except RuntimeError as exc:
        assert "previous worker" in str(exc)
    release.set()
    assert _wait(lambda: transport.stop(timeout=1.0, drain=True) is True)
    transport.start()
    assert transport.stop(timeout=1.0, drain=True) is True


@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_three_concurrent_lane_producers_preserve_each_instrument_fifo_under_burst(keyed_dispatch):
    seen = {"spot": [], "options": [], "futures": []}
    transport = SharedIndexEventTransport(
        lambda event: seen[event.lane].append(event.record.timestamp_ns if event.lane == 'spot' else event.provider_sequence_number),
        keyed_dispatch=keyed_dispatch, capacity_per_lane=1024,
        partitions_per_lane=4,
    )
    transport.start()
    start = Barrier(4)
    errors = []

    def produce(lane, kind, token, session):
        try:
            start.wait(timeout=1.0)
            for sequence in range(1, 101):
                record = _record(token, kind, sequence, session=session)
                if not transport.enqueue(record):
                    errors.append((lane, sequence))
                    return
        except Exception as exc:
            errors.append((lane, repr(exc)))

    producers = [
        Thread(target=produce, args=("spot", InstrumentType.INDEX, "IDX-1", "process:3:0:1")),
        Thread(target=produce, args=("options", InstrumentType.OPTION, "OPT-1", "process:3:1:1")),
        Thread(target=produce, args=("futures", InstrumentType.FUTURE, "FUT-1", "process:3:2:1")),
    ]
    try:
        for producer in producers:
            producer.start()
        start.wait(timeout=1.0)
        for producer in producers:
            producer.join(timeout=2.0)
        assert all(not producer.is_alive() for producer in producers)
        assert errors == []
        assert _wait(lambda: all(len(values) == 100 for values in seen.values()))
        assert seen['spot'] == sorted(seen['spot'])
        assert seen['options'] == list(range(1, 101))
        assert seen['futures'] == list(range(1, 101))
        snapshot = transport.snapshot()["lanes"]
        assert all(snapshot[lane]["accepted"] == 100 for lane in seen)
        assert all(snapshot[lane]["overflow_events"] == 0 for lane in seen)
    finally:
        assert transport.stop(timeout=2.0)

def test_handler_failure_fences_only_its_lane_until_full_transport_restart():
    entered, release, futures_done = Event(), Event(), Event()
    spot_attempts = []

    def handler(event):
        if event.lane == "spot":
            spot_attempts.append(event.record.timestamp_ns)
            if len(spot_attempts) == 1:
                entered.set()
                assert release.wait(timeout=2.0)
                raise OSError("injected durable writer failure")
        else:
            futures_done.set()

    transport = SharedIndexEventTransport(handler, capacity_per_lane=8, partitions_per_lane=1)
    transport.start()
    try:
        assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 1))
        assert entered.wait(timeout=1.0)
        assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 2))
        assert transport.enqueue(_record("FUT", InstrumentType.FUTURE, 1))
        assert futures_done.wait(timeout=1.0)
        release.set()
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["status"] == "DEGRADED_HANDLER")
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["queue_depth"] == 0)
        spot = transport.snapshot()["lanes"]["spot"]
        assert spot["handler_errors"] == 1
        assert spot["handler_failure_discarded"] == 1
        assert spot["processed"] == 0
        assert transport.snapshot()["lanes"]["futures"]["processed"] == 1
        assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 3)) is False
    finally:
        release.set()
        assert transport.stop(timeout=2.0, drain=True)

    transport.start()
    try:
        assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 4))
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["processed"] == 1)
        assert transport.snapshot()["lanes"]["spot"]["status"] == "RUNNING"
    finally:
        assert transport.stop(timeout=2.0, drain=True)


@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_unexpected_partition_worker_exit_accounts_for_pending_events_and_is_restartable(keyed_dispatch):
    entered, release = Event(), Event()
    transport = SharedIndexEventTransport(lambda _event: None, keyed_dispatch=keyed_dispatch, capacity_per_lane=8, partitions_per_lane=1)
    original_worker = transport._run_partition

    def exit_spot_worker(lane, partition, queue, stop):
        if lane != "spot":
            return original_worker(lane, partition, queue, stop)
        event = queue.get(timeout=1.0)
        entered.set()
        assert release.wait(timeout=2.0)
        if not keyed_dispatch:
            queue.task_done()
        # The keyed queue deliberately retains the orphaned claim so the
        # supervisor can account for its uncertain delivery on retirement.
        # Simulate a worker that exits unexpectedly without processing the
        # event it already dequeued; the following event remains unserviced.
        return None

    transport._run_partition = exit_spot_worker
    transport.start()
    assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 1))
    assert entered.wait(timeout=1.0)
    assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 2))
    release.set()
    assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["workers"] == 0)
    spot = transport.snapshot()["lanes"]["spot"]
    assert spot["status"] == "DEGRADED_WORKER_EXIT"
    assert spot["queue_depth"] == 1
    assert transport.stop(timeout=2.0, drain=True) is True
    assert transport.snapshot()["lanes"]["spot"]["shutdown_discarded"] == 1
    assert transport.snapshot()["lanes"]["spot"]["orphaned_claims_discarded"] == int(keyed_dispatch)

    transport._run_partition = original_worker
    transport.start()
    try:
        assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 3))
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["processed"] == 1)
    finally:
        release.set()
        assert transport.stop(timeout=2.0, drain=True)

def test_quiescent_restart_clears_fault_latch_after_timed_out_off():
    entered, release = Event(), Event()
    attempts = {"count": 0}

    def handler(_event):
        attempts["count"] += 1
        if attempts["count"] == 1:
            entered.set()
            assert release.wait(timeout=2.0)
            raise OSError("late handler failure after OFF timeout")

    transport = SharedIndexEventTransport(handler, capacity_per_lane=4, partitions_per_lane=1)
    transport.start()
    assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 1))
    assert entered.wait(timeout=1.0)
    assert transport.stop(timeout=0.01, drain=True) is False

    release.set()
    assert _wait(lambda: transport.snapshot()["total_worker_count"] == 0)
    # The original OFF timed out before the handler raised. A later ON is safe
    # only now that the old worker exited and its queue is empty.
    transport.start()
    try:
        assert transport.snapshot()["lanes"]["spot"]["status"] == "RUNNING"
        assert transport.enqueue(_record("SPOT", InstrumentType.INDEX, 2))
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["processed"] == 1)
        assert transport.snapshot()["lanes"]["spot"]["handler_errors"] == 1
    finally:
        assert transport.stop(timeout=2.0, drain=True)



def test_sequence_observation_is_not_reported_until_live_handler_accepts():
    entered, release = Event(), Event()
    observed = []

    def handler(event):
        entered.set()
        assert release.wait(2.0)
        return True

    transport = SharedIndexEventTransport(
        handler,
        capacity_per_lane=8,
        partitions_per_lane=1,
        on_sequence_observation=lambda key, session, sequence, status, record, event_id: observed.append(
            (key.value, session, sequence, status, record, event_id)
        ),
    )
    transport.start()
    try:
        record = _record("OBSERVE-AFTER-ACCEPT", InstrumentType.OPTION, 7)
        assert transport.enqueue(record)
        assert entered.wait(1.0)
        assert observed == []
        release.set()
        assert _wait(lambda: len(observed) == 1)
        key, session, sequence, status, seen_record, event_id = observed[0]
        assert key == record.instrument.value
        assert session == record.provider_session_id
        assert sequence == 7
        assert status == "BASELINE"
        assert seen_record is record
        assert event_id == f"{session}:{record.instrument.value}:7"
    finally:
        release.set()
        assert transport.stop(timeout=2.0)


def test_missing_provider_session_is_explicitly_epoch_unverifiable():
    from dataclasses import replace

    transport = SharedIndexEventTransport(
        lambda _event: True, capacity_per_lane=8, partitions_per_lane=1,
    )
    transport.start()
    try:
        record = replace(
            _record("UNFENCED", InstrumentType.OPTION, 1),
            provider_session_id=None,
        )
        assert transport.enqueue(record)
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["processed"] == 1)
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["epoch_unverifiable_observations"] == 1
        assert lane["epoch_verified_observations"] == 0
        assert transport.snapshot()["provider_sequence_integrity"]["latest_by_instrument"][
            record.instrument.value
        ]["status"] == "GAP_UNVERIFIABLE"
    finally:
        assert transport.stop(timeout=2.0)


def test_sequence_observation_is_not_reported_when_live_handler_rejects():
    observed = []
    transport = SharedIndexEventTransport(
        lambda _event: False,
        capacity_per_lane=8,
        partitions_per_lane=1,
        on_sequence_observation=lambda *args: observed.append(args),
    )
    transport.start()
    try:
        assert transport.enqueue(_record("OBSERVE-REJECTED", InstrumentType.OPTION, 9))
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["processed"] == 1)
        assert observed == []
    finally:
        assert transport.stop(timeout=2.0)



def test_sequence_gap_recovery_waits_for_handler_acceptance_and_keeps_event_identity():
    entered, release = Event(), Event()
    gaps = []

    def handler(event):
        # The baseline event must complete first so the provider sequence
        # tracker can observe 10. Only the gap event (13) is held to prove the
        # recovery callback waits for durable handler acceptance.
        if event.provider_sequence_number == 13:
            entered.set()
            assert release.wait(2.0)
        return True

    transport = SharedIndexEventTransport(
        handler,
        capacity_per_lane=8,
        partitions_per_lane=1,
        on_sequence_gap=lambda key, **details: gaps.append((key.value, details)),
    )
    transport.start()
    try:
        assert transport.enqueue(_record("GAP-DEFER", InstrumentType.OPTION, 10))
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["processed"] == 1)
        assert transport.enqueue(_record("GAP-DEFER", InstrumentType.OPTION, 13))
        assert entered.wait(1.0)
        assert gaps == []
        release.set()
        assert _wait(lambda: len(gaps) == 1)
        key, details = gaps[0]
        assert key == "NFO:NFO:GAP-DEFER"
        assert details == {
            "session_id": "process:3:0:1",
            "previous_sequence": 10,
            "current_sequence": 13,
        }
    finally:
        release.set()
        assert transport.stop(timeout=2.0)


def test_rejected_gap_observation_does_not_trigger_recovery_callback():
    gaps = []
    transport = SharedIndexEventTransport(
        lambda _event: False,
        capacity_per_lane=8,
        partitions_per_lane=1,
        on_sequence_gap=lambda key, **details: gaps.append((key, details)),
    )
    transport.start()
    try:
        assert transport.enqueue(_record("GAP-REJECT", InstrumentType.OPTION, 10))
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["processed"] == 1)
        assert transport.enqueue(_record("GAP-REJECT", InstrumentType.OPTION, 13))
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["processed"] == 2)
        assert gaps == []
    finally:
        assert transport.stop(timeout=2.0)

@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_end_to_end_concurrent_transport_to_durable_journal_preserves_all_events(tmp_path, keyed_dispatch):
    from threading import Barrier, Lock
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

    journal = SharedIndexObservationJournal(
        str(tmp_path / "transport-end-to-end.sqlite3"),
        queue_capacity=512,
        admission_batch_size=32,
        admission_batch_wait_seconds=0.002,
    )
    state = SharedIndexMarketDataState(admit=journal.admit_with_sequence)
    # This transport stress case intentionally spans 160 instrument identities;
    # raise only this test instance's cap so it measures transport/journal loss,
    # not the production runner's 128-instrument universe bound.
    state.MAX_INSTRUMENTS = 160
    processed = []
    processed_lock = Lock()

    def handler(event):
        accepted = state.on_record(event.record)
        if accepted:
            with processed_lock:
                processed.append(event.event_id)
        return accepted

    transport = SharedIndexEventTransport(
        handler,
        keyed_dispatch=keyed_dispatch, capacity_per_lane=256,
        partitions_per_lane=4,
    )
    producer_count = 4
    records_per_producer = 40
    barrier = Barrier(producer_count)
    producer_errors = []

    def produce(producer_index):
        try:
            barrier.wait(timeout=3.0)
            for offset in range(records_per_producer):
                if producer_index == 0:
                    record = _record(f"SPOT-{offset}", InstrumentType.INDEX, offset + 1)
                elif producer_index == 1:
                    record = _record(f"FUT-{offset}", InstrumentType.FUTURE, offset + 1)
                else:
                    record = _record(
                        f"OPT-{producer_index}-{offset}",
                        InstrumentType.OPTION,
                        offset + 1,
                        session=f"process:3:{producer_index}:1",
                    )
                if not transport.enqueue(record):
                    raise AssertionError(f"transport rejected producer={producer_index}, offset={offset}")
        except Exception as exc:
            producer_errors.append(exc)

    producers = [
        Thread(target=produce, args=(index,))
        for index in range(producer_count)
    ]
    transport.start()
    try:
        for producer in producers:
            producer.start()
        for producer in producers:
            producer.join(timeout=10.0)
        assert all(not producer.is_alive() for producer in producers)
        assert producer_errors == []

        expected = producer_count * records_per_producer
        assert _wait(lambda: len(processed) == expected, timeout=10.0)
        assert _wait(
            lambda: journal.snapshot()["admission"]["inserted"] == expected,
            timeout=10.0,
        )

        replay = journal.replay_all_arrivals_page(limit=expected + 1)
        events = replay["events"]
        sequences = [event.sequence for event in events]
        assert len(events) == expected
        assert len(set(sequences)) == expected
        assert sequences == sorted(sequences)
        assert sequences == list(range(min(sequences), min(sequences) + expected))
        assert len(processed) == expected
        assert state.snapshot()["durable_admitted_ticks"] == expected
        assert state.snapshot()["accepted_ticks"] == expected

        transport_snapshot = transport.snapshot()
        assert transport_snapshot["total_worker_count"] == 12
        assert all(
            lane["handler_errors"] == 0
            for lane in transport_snapshot["lanes"].values()
        )
        admission = journal.snapshot()["admission"]
        assert admission["writer_failed"] is False
        assert admission["inserted"] == expected
    finally:
        assert transport.stop(timeout=10.0, drain=True)
        journal.close(timeout=10.0)


def test_transport_handler_failure_fences_lane_and_does_not_claim_durable_acceptance():
    calls = []
    entered, release = Event(), Event()

    def handler(event):
        calls.append(event.record.symbol)
        if len(calls) == 1:
            entered.set()
            assert release.wait(2.0)
            raise OSError("simulated durable journal failure")
        return True

    transport = SharedIndexEventTransport(
        handler,
        capacity_per_lane=8,
        partitions_per_lane=1,
    )
    transport.start()
    try:
        assert transport.enqueue(_record("FAIL-1", InstrumentType.INDEX, 1))
        assert entered.wait(1.0)
        assert transport.enqueue(_record("FAIL-2", InstrumentType.INDEX, 2))
        release.set()
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["handler_errors"] == 1)
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["handler_failure_discarded"] == 1)
        assert transport.enqueue(_record("FAIL-3", InstrumentType.INDEX, 3)) is False
        lane = transport.snapshot()["lanes"]["spot"]
        assert lane["status"] == "DEGRADED_HANDLER"
        assert lane["processed"] == 0
        assert lane["handler_failure_rejected"] == 1
        assert lane["handler_failure_discarded"] == 1
        assert calls == ["index-FAIL-1"]
    finally:
        release.set()
        assert transport.stop(timeout=2.0, drain=True)



def test_hot_partition_can_borrow_lane_capacity_without_cross_lane_starvation():
    entered, release, future_done = Event(), Event(), Event()
    seen = []

    def handler(event):
        if event.lane == "options":
            if not seen:
                entered.set()
                assert release.wait(3.0)
            seen.append(event.provider_sequence_number)
        elif event.lane == "futures":
            future_done.set()
        return True

    transport = SharedIndexEventTransport(handler, capacity_per_lane=8, partitions_per_lane=4)
    transport.start()
    try:
        assert transport.enqueue(_record("HOT-OPTION", InstrumentType.OPTION, 1))
        assert entered.wait(1.0)
        # Same instrument hashes to the same partition. The old 2-slot
        # partition rejected the fourth observation with 6 free lane slots.
        for sequence in range(2, 10):
            assert transport.enqueue(_record("HOT-OPTION", InstrumentType.OPTION, sequence))
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["queue_depth"] == lane["queue_capacity"] == 8
        assert max(lane["partition_queue_depths"]) == 8
        assert lane["overflow_events"] == 0
        assert transport.enqueue(_record("FUT", InstrumentType.FUTURE, 1))
        assert future_done.wait(1.0)
        release.set()
        assert _wait(lambda: len(seen) == 9)
        assert seen == list(range(1, 10))
        assert transport.snapshot()["lanes"]["options"]["overflow_discarded"] == 0
    finally:
        release.set()
        assert transport.stop(timeout=3.0)


def test_shared_lane_budget_rejects_new_events_without_fencing_accepted_fifo():
    entered, release = Event(), Event()

    def handler(event):
        entered.set()
        assert release.wait(3.0)

    transport = SharedIndexEventTransport(handler, capacity_per_lane=4, partitions_per_lane=2)
    transport.start()
    try:
        assert transport.enqueue(_record("HOT-OPTION", InstrumentType.OPTION, 1))
        assert entered.wait(1.0)
        for sequence in range(2, 6):
            assert transport.enqueue(_record("HOT-OPTION", InstrumentType.OPTION, sequence))
        assert not transport.enqueue(_record("HOT-OPTION", InstrumentType.OPTION, 6))
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["status"] == "RUNNING"
        assert lane["queue_depth"] == 4
        assert lane["overflow_events"] == lane["overflow_rejected"] == 1
        assert lane["local_delivery_loss_events"] == 1
    finally:
        release.set()
        assert transport.stop(timeout=3.0)
    lane = transport.snapshot()["lanes"]["options"]
    assert lane["overflow_discarded"] == 0
    assert lane["processed"] == 5


def test_handler_declines_are_distinct_from_successful_processing():
    transport = SharedIndexEventTransport(lambda event: False, capacity_per_lane=4, partitions_per_lane=1)
    transport.start()
    try:
        assert transport.enqueue(_record("DECLINED", InstrumentType.OPTION, 1))
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["processed"] == 1)
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["handler_declined"] == 1
        assert lane["handler_errors"] == 0
    finally:
        assert transport.stop(timeout=2.0)


def test_exact_repeat_and_unverified_duplicate_never_report_delivery():
    seen = []
    transport = SharedIndexEventTransport(lambda event: seen.append(event.record))
    transport.start()
    try:
        record = replace(_record("DUP", InstrumentType.OPTION, 11),
                         exchange_timestamp_ns=1_000, timestamp_ns=1_000,
                         received_at_monotonic_ns=10, received_at_wall_ns=20,
                         payload={"sequence_number": 11, "last_traded_price": 10000})
        assert transport.enqueue_result(record) is TransportAdmission.ACCEPTED
        repeat = replace(record, received_at_monotonic_ns=30, received_at_wall_ns=40)
        assert transport.enqueue_result(repeat) is TransportAdmission.EXACT_DUPLICATE_REJECTED
        assert transport.enqueue(repeat) is False
        changed = replace(repeat, ltp=101.0, payload={"last_traded_price": 10100})
        assert transport.enqueue_result(changed) is TransportAdmission.REJECTED
        assert transport.enqueue_result(replace(repeat, exchange_timestamp_ns=None)) is TransportAdmission.REJECTED
        assert _wait(lambda: len(seen) == 1)
        lane = transport.snapshot()["lanes"]["options"]
        assert lane["accepted"] == 1
        assert lane["provider_sequence_duplicate_rejected"] == 4
        assert lane["provider_sequence_exact_duplicate_rejected"] == 2
        assert lane["provider_sequence_unverified_duplicate_rejected"] == 2
    finally:
        assert transport.stop(timeout=2.0)


def test_worker_service_and_active_age_include_blocked_handler():
    entered, release = Event(), Event()

    def handler(event):
        entered.set()
        assert release.wait(2.0)

    transport = SharedIndexEventTransport(handler, partitions_per_lane=1)
    transport.start()
    try:
        assert transport.enqueue(_record("SLOW", InstrumentType.FUTURE, 1))
        assert entered.wait(1.0)
        assert transport.enqueue(_record("SLOW", InstrumentType.FUTURE, 2))
        lane = transport.snapshot()["lanes"]["futures"]
        assert lane["in_flight"] == 1
        assert lane["queue_depth"] == 1
        assert lane["oldest_in_flight_age_ns"] > 0
        assert lane["worker_service_completed"] == 0
        release.set()
        assert _wait(lambda: transport.snapshot()["lanes"]["futures"]["worker_service_completed"] == 2)
        lane = transport.snapshot()["lanes"]["futures"]
        assert lane["oldest_in_flight_age_ns"] == 0
        assert lane["worker_service_total_ns"] >= lane["worker_service_max_ns"] > 0
        assert lane["worker_service_last_ns"] > 0
    finally:
        release.set()
        assert transport.stop(timeout=2.0)


def test_hung_lane_recovery_retires_only_when_old_worker_exits_and_healthy_lanes_continue():
    entered, release = Event(), Event()
    seen = []
    def handler(event):
        if event.lane == "options" and event.provider_sequence_number == 1:
            entered.set()
            release.wait(5)
        seen.append((event.lane, event.provider_sequence_number))

    transport = SharedIndexEventTransport(handler, capacity_per_lane=2,
                                          partitions_per_lane=1, handler_stall_seconds=.02)
    transport.start()
    try:
        assert transport.enqueue(_record("O", InstrumentType.OPTION, 1))
        assert entered.wait(1)
        assert transport.enqueue(_record("O", InstrumentType.OPTION, 2))
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_HANDLER_STALL")
        initial = {lane: tuple(transport._lane_workers_locked(lane)) for lane in ("spot", "options", "futures")}
        assert transport.recover_lane("options", timeout=.01)["status"] == "PENDING_OLD_WORKERS"
        assert transport.enqueue_result(_record("O", InstrumentType.OPTION, 3)) is TransportAdmission.LANE_FENCED
        assert transport.recover_lane("options", timeout=.01)["status"] == "PENDING_OLD_WORKERS"
        for sequence in range(1, 6):
            assert transport.enqueue(_record("F", InstrumentType.FUTURE, sequence))
            assert _wait(lambda: ("futures", sequence) in seen)
            assert transport.enqueue(_record("S", InstrumentType.INDEX, sequence))
            assert _wait(lambda: len([row for row in seen if row[0] == "spot"]) == sequence)
        assert all(worker.is_alive() for worker in initial["options"])
        assert tuple(transport._lane_workers_locked("options")) == initial["options"]
        release.set()
        assert _wait(lambda: transport.recover_lane("options", timeout=.1)["status"] in {"RECOVERED", "NO_ACTION"})
        assert not any(worker.is_alive() for worker in initial["options"])
        for lane in ("spot", "futures"):
            assert tuple(transport._lane_workers_locked(lane)) == initial[lane]
        assert transport.enqueue(_record("O", InstrumentType.OPTION, 4))
        assert _wait(lambda: ("options", 4) in seen)
        snapshot = transport.snapshot()
        lane = snapshot["lanes"]["options"]
        assert lane["lane_generation"] == 2
        assert lane["recovery_attempts"] == lane["recovery_completed"] == 1
        assert lane["local_delivery_loss_events"] == 2
        assert lane["local_delivery_continuity"] == "LOCAL_LOSS_UNRECOVERED"
        assert snapshot["lanes"]["spot"]["lane_generation"] == snapshot["lanes"]["futures"]["lane_generation"] == 1
        assert ("options", 2) not in seen
    finally:
        release.set()
        assert transport.stop(timeout=1)


@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_full_lane_duplicate_never_fences_or_advances_rejected_sequence(keyed_dispatch):
    entered, release = Event(), Event()
    transport = SharedIndexEventTransport(
        lambda event: (entered.set(), release.wait(5)),
        keyed_dispatch=keyed_dispatch, capacity_per_lane=1, partitions_per_lane=1,
    )
    transport.start()
    try:
        first = replace(_record("F", InstrumentType.FUTURE, 1), exchange_timestamp_ns=100)
        second = replace(_record("F", InstrumentType.FUTURE, 2), exchange_timestamp_ns=101)
        assert transport.enqueue(first)
        assert entered.wait(1)
        assert transport.enqueue(second)
        assert transport.enqueue_result(second) is TransportAdmission.EXACT_DUPLICATE_REJECTED
        assert transport.snapshot()["lanes"]["futures"]["status"] == "RUNNING"
        assert transport.enqueue_result(_record("F", InstrumentType.FUTURE, 3)) is TransportAdmission.REJECTED
        cursor = transport.snapshot()["provider_sequence_integrity"]["latest_by_instrument"]["NFO:NFO:F"]
        assert cursor["current"] == 2
        release.set()
        assert _wait(lambda: transport.snapshot()["lanes"]["futures"]["queue_depth"] == 0)
        assert transport.enqueue(_record("F", InstrumentType.FUTURE, 4))
        integrity = transport.snapshot()["provider_sequence_integrity"]
        assert integrity["last_gaps_by_instrument"]["NFO:NFO:F"]["missing_count"] == 1
        assert integrity["scope"] == "PROVIDER_INGRESS_NOT_DURABLE_DELIVERY"
    finally:
        release.set()
        assert transport.stop(timeout=1)


@pytest.mark.parametrize("keyed_dispatch", [False, True])
def test_partial_replacement_thread_start_failure_preserves_fence_and_retries(monkeypatch, keyed_dispatch):
    transport = SharedIndexEventTransport(
        lambda event: (_ for _ in ()).throw(RuntimeError("injected")) if event.lane == "spot" else None,
        keyed_dispatch=keyed_dispatch, capacity_per_lane=8, partitions_per_lane=2,
    )
    transport.start()
    try:
        assert transport.enqueue(_record("S", InstrumentType.INDEX, 1))
        assert _wait(lambda: transport.snapshot()["lanes"]["spot"]["status"] == "DEGRADED_HANDLER")
        futures_workers = tuple(transport._lane_workers_locked("futures"))
        original_start = Thread.start
        def fail_second(worker):
            if worker.name == "shared-index-events-spot-1":
                raise RuntimeError("injected thread start failure")
            return original_start(worker)
        monkeypatch.setattr(Thread, "start", fail_second)
        assert transport.recover_lane("spot", timeout=1)["status"] == "RETRY_START_FAILED"
        assert transport.snapshot()["lanes"]["spot"]["status"] == "DEGRADED_RECOVERING"
        assert transport.enqueue_result(_record("S", InstrumentType.INDEX, 2)) is TransportAdmission.LANE_FENCED
        assert transport.enqueue(_record("F", InstrumentType.FUTURE, 1))
        assert _wait(lambda: transport.snapshot()["lanes"]["futures"]["processed"] == 1)
        monkeypatch.setattr(Thread, "start", original_start)
        assert transport.recover_lane("spot", timeout=1)["status"] == "RECOVERED"
        assert tuple(transport._lane_workers_locked("futures")) == futures_workers
        lane = transport.snapshot()["lanes"]["spot"]
        assert lane["workers"] == 2
        assert lane["recovery_start_errors"] == 1
    finally:
        assert transport.stop(timeout=1)


@pytest.mark.parametrize("keyed_dispatch", [False, True])
@pytest.mark.parametrize("continuation_admission, options_workers", [(True, 12), (False, 32)])
def test_asymmetric_partitions_keep_fifo_and_restart_only_faulted_lane(keyed_dispatch, continuation_admission, options_workers):
    from collections import defaultdict
    from threading import Lock
    from app.market_data.shared_index_event_transport import production_partition_counts

    counts = production_partition_counts(continuation_admission=continuation_admission)
    assert dict(counts) == {"spot": 4, "options": options_workers, "futures": 4}
    seen = defaultdict(list)
    seen_lock = Lock()
    def observed_count():
        with seen_lock:
            return sum(map(len, seen.values()))

    def healthy_observed():
        with seen_lock:
            return any("HEALTHY-FUT" in key for key in seen)
    entered, release = Event(), Event()
    fail_token = "OPTION-FAULT"

    def handle(event):
        if event.record.instrument.token == fail_token:
            entered.set()
            assert release.wait(3)
            raise RuntimeError("injected partition fault")
        with seen_lock:
            seen[event.instrument_key].append((event.partition, event.provider_sequence_number))
        return True

    transport = SharedIndexEventTransport(
        handle, keyed_dispatch=keyed_dispatch, capacity_per_lane=256, partition_counts=counts,
    )
    transport.start()
    try:
        initial = transport.snapshot()
        assert initial["total_worker_count"] == 8 + options_workers
        assert initial["partition_counts"] == dict(counts)
        for sequence in range(1, 5):
            for token in range(48):
                assert transport.enqueue(_record(f"OPT-{token}", InstrumentType.OPTION, sequence))
        assert _wait(lambda: observed_count() == 192)
        assert len({items[0][0] for items in seen.values()}) > 4
        assert all(len({part for part, _ in items}) == 1
                   and [seq for _, seq in items] == [1, 2, 3, 4]
                   for items in seen.values())
        assert transport.enqueue(_record(fail_token, InstrumentType.OPTION, 1))
        assert entered.wait(2)
        assert transport.enqueue(_record("HEALTHY-FUT", InstrumentType.FUTURE, 1))
        assert _wait(healthy_observed)
        release.set()
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_HANDLER")
        assert transport.recover_lane("options", timeout=2)["status"] == "RECOVERED"
        final = transport.snapshot()
        assert final["total_worker_count"] == 8 + options_workers
        assert final["lanes"]["options"]["workers"] == options_workers
        assert final["lanes"]["options"]["lane_generation"] == initial["lanes"]["options"]["lane_generation"] + 1
        for lane in ("spot", "futures"):
            assert final["lanes"][lane]["lane_generation"] == initial["lanes"][lane]["lane_generation"]
            assert final["lanes"][lane]["status"] == "RUNNING"
    finally:
        release.set()
        assert transport.stop(timeout=3)


def test_asymmetric_partition_counts_have_a_strict_resource_bound():
    import pytest

    for counts in ({"spot": 1, "options": 1},
                   {"spot": 1, "options": 17, "futures": 1},
                   {"spot": True, "options": 1, "futures": 1},
                   {"spot": 1, "options": 0, "futures": 1},
                   {"spot": 1, "options": 3, "futures": 1}):
        with pytest.raises(ValueError):
            SharedIndexEventTransport(lambda event: True, capacity_per_lane=2, partition_counts=counts)
    for counts in ({"spot": 1, "options": 33, "futures": 1},
                   {"spot": 17, "options": 1, "futures": 1},
                   {"spot": 1, "options": 1, "futures": 17}):
        with pytest.raises(ValueError):
            SharedIndexEventTransport(lambda event: True, capacity_per_lane=64, partition_counts=counts)
    transport = SharedIndexEventTransport(lambda event: True, capacity_per_lane=2,
                                          partition_counts={"spot": 1, "options": 2, "futures": 1})
    transport.start()
    try:
        assert transport.snapshot()["total_worker_count"] == 4
    finally:
        assert transport.stop()


def test_keyed_dispatch_bypasses_hash_collision_but_preserves_callback_fifo():
    entered, release, unrelated, second = Event(), Event(), Event(), Event()
    calls = []

    def handle(event):
        calls.append(("handler", event.instrument_key, event.provider_sequence_number))
        if event.instrument_key != first_key:
            unrelated.set()
        elif event.provider_sequence_number == 2:
            second.set()
        return True

    def observe(instrument, session, sequence, *_args):
        if instrument.value == first_key and sequence == 1:
            entered.set()
            assert release.wait(3)
        calls.append(("callback", instrument.value, sequence))

    transport = SharedIndexEventTransport(handle, capacity_per_lane=16,
                                          partitions_per_lane=2, keyed_dispatch=True,
                                          on_sequence_observation=observe)
    first = _record("BLOCKED-KEY", InstrumentType.OPTION, 1)
    first_key = first.instrument.value
    partition = transport._partition_for(first_key, "options")
    colliding = next(_record(f"COLLISION-{i}", InstrumentType.OPTION, 1)
                     for i in range(100)
                     if transport._partition_for(f"NFO:NFO:COLLISION-{i}", "options") == partition)
    transport.start()
    try:
        assert transport.enqueue(first)
        assert entered.wait(2)
        assert transport.enqueue(_record("BLOCKED-KEY", InstrumentType.OPTION, 2))
        assert transport.enqueue(colliding)
        # The unrelated colliding key can run even while the earlier key's
        # observation callback is blocked; the same key cannot overtake it.
        assert unrelated.wait(2)
        assert not second.is_set()
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["waiting_keys"] == 1)
        info = transport.snapshot()["lanes"]["options"]
        assert info["dispatch_policy"] == "KEYED_READY_FIFO"
        assert info["partition_depth_semantics"] == "LOGICAL_HASH_BUCKETS"
        assert info["partition_queue_depths"][partition] == 1
        release.set()
        assert second.wait(2)
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["active_keys"] == 0)
        assert calls.index(("callback", first_key, 1)) < calls.index(("handler", first_key, 2))
    finally:
        release.set()
        assert transport.stop(timeout=2)


def test_keyed_dispatch_round_robin_and_empty_keys_are_reclaimed():
    first, release = Event(), Event()
    seen = []

    def handle(event):
        seen.append((event.record.instrument.token, event.provider_sequence_number))
        if seen == [("HOT", 1)]:
            first.set()
            assert release.wait(3)
        return True

    transport = SharedIndexEventTransport(handle, capacity_per_lane=16,
                                          partitions_per_lane=1, keyed_dispatch=True)
    transport.start()
    try:
        assert transport.enqueue(_record("HOT", InstrumentType.OPTION, 1))
        assert first.wait(2)
        for token, sequence in (("HOT", 2), ("HOT", 3), ("COLD-A", 1), ("COLD-B", 1)):
            assert transport.enqueue(_record(token, InstrumentType.OPTION, sequence))
        info = transport.snapshot()["lanes"]["options"]
        assert (info["queue_depth"], info["ready_keys"], info["waiting_keys"], info["active_keys"]) == (4, 2, 3, 1)
        release.set()
        assert _wait(lambda: len(seen) == 5)
        assert seen == [("HOT", 1), ("COLD-A", 1), ("COLD-B", 1), ("HOT", 2), ("HOT", 3)]
        for batch in range(20):
            for i in range(10):
                assert transport.enqueue(_record(f"CHURN-{batch}-{i}", InstrumentType.OPTION, 1))
            assert _wait(lambda: transport.snapshot()["lanes"]["options"]["active_keys"] == 0
                         and transport.snapshot()["lanes"]["options"]["queue_depth"] == 0)
        info = transport.snapshot()["lanes"]["options"]
        assert (info["ready_keys"], info["waiting_keys"], info["active_keys"]) == (0, 0, 0)
        assert info["workers"] == 1
    finally:
        release.set()
        assert transport.stop(timeout=2)


def test_keyed_dispatch_saturation_preserves_active_key_and_healthy_lane():
    entered, release, healthy = Event(), Event(), Event()
    seen = []

    def handle(event):
        seen.append((event.record.instrument.token, event.provider_sequence_number))
        if event.record.instrument.token == "BLOCK" and event.provider_sequence_number == 1:
            entered.set()
            assert release.wait(3)
        if event.lane == "futures":
            healthy.set()
        return True

    transport = SharedIndexEventTransport(handle, capacity_per_lane=4,
                                          partitions_per_lane=2, keyed_dispatch=True)
    transport.start()
    try:
        assert transport.enqueue(_record("BLOCK", InstrumentType.OPTION, 1))
        assert entered.wait(2)
        for seq in range(2, 6):
            assert transport.enqueue(_record("BLOCK", InstrumentType.OPTION, seq))
        assert not transport.enqueue(_record("BLOCK", InstrumentType.OPTION, 6))
        initial = transport.snapshot()["lanes"]
        assert initial["options"]["queue_depth"] == 4
        assert initial["options"]["status"] == "RUNNING"
        assert initial["options"]["overflow_rejected"] == 1
        assert initial["options"]["overflow_discarded"] == 0
        assert transport.enqueue(_record("HEALTHY", InstrumentType.FUTURE, 1))
        assert healthy.wait(2)
        release.set()
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["processed"] == 5)
        assert transport.enqueue(_record("BLOCK", InstrumentType.OPTION, 7))
        assert _wait(lambda: ("BLOCK", 7) in seen)
        final = transport.snapshot()["lanes"]
        assert final["options"]["lane_generation"] == initial["options"]["lane_generation"]
        assert final["futures"]["lane_generation"] == initial["futures"]["lane_generation"]
        assert [seq for key, seq in seen if key == "BLOCK"] == [1, 2, 3, 4, 5, 7]
        assert final["options"]["overflow_discarded"] == 0
    finally:
        release.set()
        assert transport.stop(timeout=2)


def test_keyed_orphaned_claim_is_counted_and_only_retired_after_worker_exit():
    entered, release, seen = Event(), Event(), []
    transport = SharedIndexEventTransport(lambda event: seen.append(event.instrument_key),
                                          capacity_per_lane=4, partitions_per_lane=1, keyed_dispatch=True)
    original = transport._run_partition
    def injected_exit(lane, partition, queue, stop):
        if lane != "options":
            return original(lane, partition, queue, stop)
        queue.get(timeout=1)
        entered.set()
        assert release.wait(2)
        # Deliberate crash between dequeue and registering/acknowledging handler.
    transport._run_partition = injected_exit
    transport.start()
    try:
        assert transport.enqueue(_record("ORPHAN", InstrumentType.OPTION, 1))
        assert entered.wait(1)
        assert transport.enqueue(_record("ORPHAN", InstrumentType.OPTION, 2))
        release.set()
        assert _wait(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_WORKER_EXIT")
        transport._run_partition = original
        assert transport.recover_lane("options", timeout=1)["status"] == "RECOVERED"
        info = transport.snapshot()["lanes"]["options"]
        assert info["orphaned_claims_discarded"] == info["recovery_discarded"] == 1
        assert info["active_keys"] == info["waiting_keys"] == 0
        assert info["local_delivery_loss_events"] == 2
        assert transport.enqueue(_record("ORPHAN", InstrumentType.OPTION, 3))
        assert _wait(lambda: seen == ["NFO:NFO:ORPHAN"])
    finally:
        release.set()
        assert transport.stop(timeout=1)


def test_keyed_idle_workers_wait_for_events_and_retirement_without_polling(monkeypatch):
    from threading import Event, Lock
    from app.market_data.shared_index_event_transport import LANES

    transport = SharedIndexEventTransport(lambda _: True, keyed_dispatch=True,
                                          partitions_per_lane=2)
    entered = {lane: Event() for lane in LANES}
    waits = {lane: [] for lane in LANES}
    lock = Lock()
    for lane in LANES:
        condition = transport._queues[lane][0]._condition
        original = condition.wait
        def observe(timeout=None, *, lane=lane, original=original):
            with lock:
                waits[lane].append(timeout)
                if len(waits[lane]) >= 2:
                    entered[lane].set()
            return original(timeout)
        monkeypatch.setattr(condition, "wait", observe)
    transport.start()
    try:
        assert all(event.wait(2) for event in entered.values())
        assert transport.snapshot()["worker_wait_policy"] == "EVENT_DRIVEN_KEYED"
        with lock:
            assert all(all(value is None for value in calls) for calls in waits.values())
        assert transport.stop(timeout=2)
        assert transport.snapshot()["total_worker_count"] == 0
        # Reused queues receive a new stop event on restart.
        transport.start()
        assert transport.stop(timeout=2)
    finally:
        transport.stop(timeout=2)


def test_transport_diagnostic_materialization_does_not_hold_ingress_lock(monkeypatch):
    from threading import Event, Thread
    from app.market_data.provider_sequence_tracker import ProviderSequenceTracker
    entered, release, admitted = Event(), Event(), Event()
    transport = SharedIndexEventTransport(lambda _: True, keyed_dispatch=True, partitions_per_lane=1)
    original = ProviderSequenceTracker._detach_snapshot
    def block(captured):
        entered.set()
        assert release.wait(5)
        return original(captured)
    monkeypatch.setattr(ProviderSequenceTracker, "_detach_snapshot", staticmethod(block))
    snapshots = []
    transport.start()
    reader = Thread(target=lambda: snapshots.append(transport.snapshot()))
    writer = Thread(target=lambda: (transport.enqueue(_record("f", InstrumentType.FUTURE, 1)), admitted.set()))
    try:
        reader.start()
        assert entered.wait(2)
        writer.start()
        assert admitted.wait(2), "diagnostic formatting blocked ingress"
        release.set()
        reader.join(3)
        writer.join(3)
        assert not reader.is_alive() and not writer.is_alive()
        assert snapshots[0]["provider_sequence_integrity"]["observations"] == 0
        assert snapshots[0]["lanes"]["futures"]["accepted"] == 0
        assert transport.snapshot()["lanes"]["futures"]["accepted"] == 1
    finally:
        release.set()
        reader.join(3)
        if writer.ident is not None:
            writer.join(3)
        assert transport.stop(timeout=3)



def test_out_of_order_diagnostic_is_bounded_and_does_not_expose_session_identity():
    session = "private-broker-session:3:2:1"
    transport = SharedIndexEventTransport(
        lambda event: None, capacity_per_lane=16, partitions_per_lane=2,
    )
    transport.start()
    try:
        first = _record("FUT-SEQ", InstrumentType.FUTURE, 100, session=session)
        older = _record("FUT-SEQ", InstrumentType.FUTURE, 97, session=session)
        assert transport.enqueue_result(first) is TransportAdmission.ACCEPTED
        assert transport.enqueue_result(older) is TransportAdmission.REJECTED
        lane = transport.snapshot()["lanes"]["futures"]
        assert lane["last_out_of_order_sequence"]["previous"] == 100
        assert lane["last_out_of_order_sequence"]["current"] == 97
        assert lane["last_out_of_order_sequence"]["exchange_time_order"] == "UNVERIFIABLE"
        assert lane["provider_sequence_out_of_order_rejected"] == 1
        assert lane["last_error"] is None
        assert session not in str(lane)
        assert "FUT-SEQ" not in str(lane)
        assert transport.enqueue_result(
            _record("FUT-SEQ", InstrumentType.FUTURE, 101, session=session)
        ) is TransportAdmission.ACCEPTED
    finally:
        assert transport.stop(timeout=2.0)



@pytest.mark.parametrize(
    ("current_timestamp", "expected_order"),
    [(2_000_000, "NEWER"), (1_000_000, "SAME"), (500_000, "OLDER")],
)
def test_rejected_sequence_diagnostic_compares_exchange_time_without_admitting(
    current_timestamp, expected_order,
):
    transport = SharedIndexEventTransport(
        lambda event: None, capacity_per_lane=16, partitions_per_lane=2,
    )
    transport.start()
    try:
        first = replace(
            _record("FUT-TIME", InstrumentType.FUTURE, 100),
            exchange_timestamp_ns=1_000_000,
        )
        older_sequence = replace(
            _record("FUT-TIME", InstrumentType.FUTURE, 99),
            exchange_timestamp_ns=current_timestamp,
        )
        assert transport.enqueue_result(first) is TransportAdmission.ACCEPTED
        assert transport.enqueue_result(older_sequence) is TransportAdmission.REJECTED
        diagnostic = transport.snapshot()["lanes"]["futures"]["last_out_of_order_sequence"]
        assert diagnostic["exchange_time_order"] == expected_order
        assert transport.snapshot()["lanes"]["futures"]["out_of_order_exchange_time_counts"][expected_order] == 1
        assert sum(transport.snapshot()["lanes"]["futures"]["out_of_order_exchange_time_counts"].values()) == 1
        assert diagnostic["previous_exchange_timestamp_ns"] == 1_000_000
        assert diagnostic["current_exchange_timestamp_ns"] == current_timestamp
        assert transport.snapshot()["lanes"]["futures"]["accepted"] == 1
    finally:
        assert transport.stop(timeout=2.0)


def test_sync_options_can_offer_full_durable_group_without_blocking_core():
    from threading import Lock
    from app.market_data.shared_index_event_transport import production_partition_counts

    release_ack, full_group, core_progress = Event(), Event(), Event()
    lock = Lock()
    active = set()
    completed = []

    def handle(event):
        if event.lane != "options":
            core_progress.set()
            return True
        with lock:
            active.add(event.instrument_key)
            if len(active) == 32:
                full_group.set()
        if not release_ack.wait(5):
            raise RuntimeError("test durable ACK not released")
        with lock:
            completed.append(event.instrument_key)
        return True

    transport = SharedIndexEventTransport(
        handle, capacity_per_lane=32, keyed_dispatch=True,
        partition_counts=production_partition_counts(continuation_admission=False),
    )
    transport.start()
    try:
        for token in range(32):
            assert transport.enqueue(_record(f"SYNC-{token}", InstrumentType.OPTION, 1))
        assert full_group.wait(3)
        assert not completed
        # Core has its own workers even while every options worker waits on ACK.
        assert transport.enqueue(_record("CORE-FUT", InstrumentType.FUTURE, 1))
        assert core_progress.wait(2)
        release_ack.set()
        assert _wait(lambda: len(completed) == 32)
        assert len(set(completed)) == 32
    finally:
        release_ack.set()
        assert transport.stop(timeout=3)


def test_core_admission_age_hint_is_scoped_and_never_leaks_to_options():
    from app.market_data.shared_index_admission_continuation import CORE_ADMISSION_ENQUEUED_NS
    from app.market_data.shared_index_event_transport import _invoke_admission_handler

    def core_handler(_):
        assert CORE_ADMISSION_ENQUEUED_NS.get() == 123
        nested = _invoke_admission_handler(lambda _: CORE_ADMISSION_ENQUEUED_NS.get(),
                                           None, lane="options", enqueued_ns=456)
        assert nested == 0
        assert CORE_ADMISSION_ENQUEUED_NS.get() == 123
        raise RuntimeError("test handler failure")

    with pytest.raises(RuntimeError, match="test handler failure"):
        _invoke_admission_handler(core_handler, None, lane="futures", enqueued_ns=123)
    assert CORE_ADMISSION_ENQUEUED_NS.get() == 0
    assert _invoke_admission_handler(lambda _: CORE_ADMISSION_ENQUEUED_NS.get(),
                                     None, lane="spot", enqueued_ns=456) == 456
    assert CORE_ADMISSION_ENQUEUED_NS.get() == 0


def test_option_backlog_hint_is_age_bounded_and_scoped(monkeypatch):
    from app.market_data import shared_index_event_transport as transport
    from app.market_data.shared_index_admission_continuation import OPTIONS_BACKLOG
    monkeypatch.setattr(transport, "monotonic_ns", lambda: 20_000_000)
    invoke = transport._invoke_admission_handler
    assert not invoke(lambda _: OPTIONS_BACKLOG.get(), None, lane="options", enqueued_ns=12_000_001)
    def handle(_):
        assert OPTIONS_BACKLOG.get()
        assert not invoke(lambda _: OPTIONS_BACKLOG.get(), None, lane="spot", enqueued_ns=1)
        assert OPTIONS_BACKLOG.get()
        raise RuntimeError("worker fault")
    with pytest.raises(RuntimeError, match="worker fault"):
        invoke(handle, None, lane="options", enqueued_ns=12_000_000)
    assert not OPTIONS_BACKLOG.get()


def test_52_instruments_48_options_burst_blocked_ack_stale_epoch_and_restart():
    from collections import defaultdict
    from threading import Event, Lock
    from time import time_ns
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
    from app.market_data.shared_index_admission_continuation import AdmissionTicket, DeferredBatchAdmission
    from app.market_data.shared_index_event_transport import (
        PRODUCTION_CONTINUATION_LIMITS, PRODUCTION_MICROBATCH_LIMITS,
        PRODUCTION_PARTITION_COUNTS, SharedIndexEventTransport, TransportAdmission,
    )
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    blocked_key = "NFO:NFO:2000"
    blocked_entered = Event()
    release_blocked = Event()
    pending_tickets = []
    lock = Lock()
    published_by_key = defaultdict(list)

    def make_record(lane, idx, seq, *, session="proc:3:0:1"):
        symbol = "NIFTY" if idx % 2 == 0 else "BANKNIFTY"
        stamp = time_ns() - 60_000_000_000 + seq
        if lane == "options":
            return MarketDataRecord(
                InstrumentKey("NFO", "NFO", str(2000 + idx)), f"{symbol}-OPT-{idx}",
                InstrumentType.OPTION, stamp, ltp=100.0 + seq, oi=1000 + seq, volume=2000 + seq,
                underlying=symbol, expiry="2026-12-29", strike=25000 + idx * 50,
                option_type=OptionType.CALL if idx % 2 == 0 else OptionType.PUT,
                provider_session_id=session, provider_sequence_number=seq,
            )
        if lane == "spot":
            return MarketDataRecord(
                InstrumentKey("NSE", "NSE", str(100 + idx)), symbol,
                InstrumentType.INDEX, stamp, ltp=25000.0 + seq, underlying=symbol,
                provider_session_id=session, provider_sequence_number=None,
            )
        return MarketDataRecord(
            InstrumentKey("NFO", "NFO", str(300 + idx)), f"{symbol}-FUT",
            InstrumentType.FUTURE, stamp, ltp=25000.0 + seq, oi=1000 + seq, volume=2000 + seq,
            underlying=symbol, expiry="2026-12-29",
            provider_session_id=session, provider_sequence_number=seq,
        )

    def submit_batch(records):
        ticket = AdmissionTicket()
        if records[0].instrument.value == blocked_key:
            with lock:
                pending_tickets.append(ticket)
            blocked_entered.set()
        else:
            ticket._resolve()
        return ticket

    state = SharedIndexMarketDataState(
        admit=lambda _rec: (True, None),
        submit_admission=lambda rec: submit_batch((rec,)),
        submit_batch_admission=submit_batch,
        publish=lambda rec: published_by_key[rec.instrument.value].append((rec.provider_sequence_number, rec.ltp)),
    )

    def handle_batch(events):
        admission = state.begin_batch(tuple(e.record for e in events))
        if not isinstance(admission, DeferredBatchAdmission):
            return admission
        return DeferredBatchAdmission(
            admission.ticket, admission.admitted,
            lambda idx, fence: admission.resume_one(idx, fence),
        )

    transport = SharedIndexEventTransport(
        lambda _e: True,
        partition_counts=PRODUCTION_PARTITION_COUNTS,
        keyed_dispatch=True,
        continuation_limits=PRODUCTION_CONTINUATION_LIMITS,
        batch_handler=handle_batch,
        microbatch_limits=PRODUCTION_MICROBATCH_LIMITS,
    )
    transport.start()
    try:
        # 52 instruments: 2 spot, 2 futures, 48 options; burst 4 ticks each = 208 ticks.
        expected_by_key = defaultdict(list)
        for seq in range(1, 5):
            for idx in range(2):
                for lane in ("spot", "futures"):
                    rec = make_record(lane, idx, seq)
                    assert transport.enqueue_result(rec) is TransportAdmission.ACCEPTED
                    expected_by_key[rec.instrument.value].append((rec.provider_sequence_number, rec.ltp))
            for idx in range(48):
                rec = make_record("options", idx, seq)
                assert transport.enqueue_result(rec) is TransportAdmission.ACCEPTED
                expected_by_key[rec.instrument.value].append((rec.provider_sequence_number, rec.ltp))

        assert blocked_entered.wait(3)
        # All 51 unblocked instruments complete despite the blocked option key.
        deadline = time_ns() + 5_000_000_000
        while time_ns() < deadline:
            unblocked_done = sum(len(published_by_key[k]) for k in expected_by_key if k != blocked_key)
            if unblocked_done == 51 * 4:
                break
            Event().wait(0.01)
        assert sum(len(published_by_key[k]) for k in expected_by_key if k != blocked_key) == 51 * 4
        assert len(published_by_key[blocked_key]) == 0

        # Unblock the stalled option key and verify exact FIFO completion across all 52 instruments.
        release_blocked.set()
        with lock:
            for t in pending_tickets:
                if not t.done():
                    t._resolve()
        deadline = time_ns() + 5_000_000_000
        while time_ns() < deadline:
            if len(published_by_key[blocked_key]) == 4:
                break
            with lock:
                for t in pending_tickets:
                    if not t.done():
                        t._resolve()
            Event().wait(0.01)
        assert dict(published_by_key) == dict(expected_by_key)

        # Stale epoch callback is rejected without corrupting live state.
        newer = make_record("options", 1, 5, session="proc:3:0:2")
        stale = make_record("options", 1, 6, session="proc:3:0:1")
        assert transport.enqueue_result(newer) is TransportAdmission.ACCEPTED
        expected_by_key[newer.instrument.value].append((newer.provider_sequence_number, newer.ltp))
        assert transport.enqueue_result(stale) is TransportAdmission.REJECTED
        deadline = time_ns() + 3_000_000_000
        while time_ns() < deadline and len(published_by_key[newer.instrument.value]) < 5:
            Event().wait(0.01)
        assert dict(published_by_key) == dict(expected_by_key)
        snap = transport.snapshot()["lanes"]
        assert all(snap[lane]["local_delivery_loss_events"] == 0 for lane in snap)
        assert transport.stop(timeout=3, drain=True)
        # Restart cleanly after full drain.
        transport.start()
        assert transport.stop(timeout=3, drain=True)
    finally:
        with lock:
            for t in pending_tickets:
                if not t.done():
                    t._resolve()
        transport.stop(timeout=2, drain=False)

