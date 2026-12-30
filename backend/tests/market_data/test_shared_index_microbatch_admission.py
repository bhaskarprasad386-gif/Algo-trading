"""Same-key microbatch safety, parity and receipt ownership regressions."""
from collections import defaultdict
from dataclasses import replace
from random import Random
from threading import Event, current_thread
from time import monotonic, sleep, time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_admission_continuation import AdmissionTicket, DeferredBatchAdmission
from app.market_data.shared_index_event_transport import SharedIndexEventTransport
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState


def _wait(predicate, timeout=3):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return
        sleep(.005)
    assert predicate(), "condition did not become true"


def _record(key, seq, *, stamp=None, session="process:3:0:1", kind=InstrumentType.FUTURE):
    return MarketDataRecord(
        InstrumentKey("NFO", "NFO", key), key, kind,
        time_ns() - 600_000_000_000 if stamp is None else stamp,
        ltp=100 + seq, underlying="NIFTY", volume=seq, oi=seq,
        provider_session_id=session, provider_sequence_number=seq,
        **({"strike": 24000, "option_type": OptionType.CALL} if kind == InstrumentType.OPTION else {}),
    )


def _forbidden(_):
    raise AssertionError("microbatch fell back to a blocking/single admission")


def test_private_preflight_matches_sequential_state_with_eviction_and_delayed_coarse_timestamps():
    rng = Random(6138)
    durable_single, durable_batch, observed_single, observed_batch = [], [], [], []
    pending = []

    def submit(group):
        ticket = AdmissionTicket()
        pending.append((group, ticket))
        return ticket

    single = SharedIndexMarketDataState(admit=lambda record: (durable_single.append(record) or True, None),
                                        observe=observed_single.append)
    batch = SharedIndexMarketDataState(admit=_forbidden, submit_admission=_forbidden,
                                       submit_batch_admission=submit, observe=observed_batch.append)
    for state in (single, batch):
        state.MAX_TICK_HISTORY = 5
        state.MAX_OI_HISTORY = 3
        state.MAX_VOLUME_HISTORY = 3

    old = time_ns() - 600_000_000_000
    # Repeated quotes, equal-timestamp A->B->A, missing provider identity,
    # changing session, eviction, very delayed frames and invalid timestamps.
    for group_index in range(100):
        group = []
        for i in range(rng.randint(1, 16)):
            seq = rng.randint(1, 12)
            record = _record("PARITY", seq, stamp=old + rng.randint(-3, 14))
            if rng.randrange(3) == 0:
                record = replace(record, provider_session_id=None, provider_sequence_number=None)
            elif rng.randrange(3) == 0:
                record = replace(record, provider_session_id="process:3:0:2")
            if rng.randrange(4) == 0:
                record = replace(record, oi=None, volume=None)
            if rng.randrange(20) == 0:
                record = replace(record, timestamp_ns=0)
            group.append(record)
        records = tuple(group)
        expected = tuple(single.on_record(record) for record in records)
        previous_ticks = batch.snapshot()["accepted_ticks"]
        previous_durable = batch.snapshot()["durable_admitted_ticks"]
        previous_observations = tuple(observed_batch)
        result = batch.begin_batch(records)
        assert batch.snapshot()["accepted_ticks"] == previous_ticks
        assert batch.snapshot()["durable_admitted_ticks"] == previous_durable
        assert tuple(observed_batch) == previous_observations
        if any(expected):
            assert isinstance(result, DeferredBatchAdmission)
            assert result.admitted == expected
            submitted, ticket = pending.pop()
            assert submitted == tuple(record for record, keep in zip(records, expected) if keep)
            durable_batch.extend(submitted)
            ticket._resolve()
            actual = tuple(result.resume_one(i, None) for i in range(len(records)))
        else:
            actual = result
        assert actual == expected, group_index
        assert durable_batch == durable_single
        assert observed_batch == observed_single
        key = records[0].instrument.value
        assert batch.latest(key) == single.latest(key)
        for attr in ("_observation_history", "_tick_history", "_oi_history", "_volume_history", "_vptx_arrivals"):
            assert getattr(batch, attr) == getattr(single, attr), (group_index, attr)
        assert batch.snapshot()["accepted_ticks"] == single.snapshot()["accepted_ticks"]
        assert batch.snapshot()["delayed_ticks_processed"] == single.snapshot()["delayed_ticks_processed"]
    assert not pending


def test_retired_and_capacity_preflight_no_durable_submission_and_ack_revalidation():
    groups = []
    def submit(records):
        ticket = AdmissionTicket()
        groups.append((records, ticket))
        return ticket

    state = SharedIndexMarketDataState(admit=_forbidden, submit_admission=_forbidden, submit_batch_admission=submit)
    state.MAX_INSTRUMENTS = 1
    a = _record("A", 1)
    records = (a, replace(a, ltp=102, provider_sequence_number=2))
    state.retain_instruments([a.instrument])
    assert state.begin_batch((_record("B", 1),)) == (False,)
    assert not groups
    admission = state.begin_batch(records)
    assert isinstance(admission, DeferredBatchAdmission)
    assert state.latest(a.instrument.value) is None
    state.retain_instruments([])
    groups[0][1]._resolve()
    assert [admission.resume_one(i, None) for i in range(2)] == [False, False]
    snapshot = state.snapshot()
    assert snapshot["durable_admitted_ticks"] == 2
    assert snapshot["journaled_not_live_published_by_reason"]["retired_instrument"] == 2
    assert state.latest(a.instrument.value) is None
    with pytest.raises(RuntimeError, match="FIFO"):
        admission.resume_one(1, None)


def _pipeline(*, callback=None, stall=15., limit=4, futures_limit=None, synchronous=False):
    groups = defaultdict(list)
    seen, observations = [], []

    def submit(records):
        ticket = AdmissionTicket()
        groups[records[0].symbol].append((records, ticket))
        return ticket

    state = SharedIndexMarketDataState(
        admit=_forbidden, submit_admission=None if synchronous else _forbidden,
        submit_batch_admission=None if synchronous else submit,
        submit_sync_batch_admission=submit if synchronous else None,
        observe=lambda record: seen.append((record.symbol, record.ltp, current_thread().name)))

    def handle(events):
        result = state.begin_batch(tuple(event.record for event in events))
        if not isinstance(result, DeferredBatchAdmission):
            if state.durable_admission_failed():
                raise RuntimeError("durable submission failed")
            return result

        def resume_one(index, fence):
            accepted = result.resume_one(index, fence)
            if result.admitted[index] and not accepted and state.durable_admission_failed():
                raise RuntimeError("durable receipt failed")
            if accepted and callback is not None:
                callback(events[index])
            return accepted

        return DeferredBatchAdmission(result.ticket, result.admitted, resume_one)

    transport = SharedIndexEventTransport(
        _forbidden, capacity_per_lane=32, partitions_per_lane=1, keyed_dispatch=True,
        continuation_limits=None if synchronous else {"spot": 1, "options": 2, "futures": 2},
        batch_handler=None if synchronous else handle,
        synchronous_batch_handler=handle if synchronous else None,
        microbatch_limits={"spot": limit, "options": limit, "futures": futures_limit or limit},
        handler_stall_seconds=stall,
        on_sequence_observation=lambda key, _session, seq, *_: observations.append((key.token, seq)),
    )
    return state, transport, groups, seen, observations


def _cleanup(transport, groups):
    # Retire queued work without allowing additional unresolved submissions.
    with transport._lock:
        for lane in ("spot", "options", "futures"):
            transport._discard_lane_locked(lane, "shutdown_discarded")
    for group in list(groups.values()):
        for _, ticket in list(group):
            if not ticket.done():
                ticket._resolve()
    assert transport.stop(timeout=3, drain=False)


def test_bounded_claim_groups_and_independent_keys_no_coalescing():
    state, transport, groups, seen, observations = _pipeline()
    transport.start()
    try:
        old = time_ns() - 100_000_000_000
        assert transport.enqueue(_record("A", 1, stamp=old+1))
        _wait(lambda: groups["A"])
        for i in range(2, 12):
            assert transport.enqueue(_record("A", i, stamp=old+i))
        assert transport.enqueue(_record("B", 1, stamp=old+1))
        _wait(lambda: groups["B"])
        assert len(groups["A"]) == 1 and not seen
        groups["B"][0][1]._resolve()
        _wait(lambda: ("B", 1) in observations)
        groups["A"][0][1]._resolve()
        for index, size in ((1, 4), (2, 4), (3, 2)):
            _wait(lambda: len(groups["A"]) > index)
            records, ticket = groups["A"][index]
            assert len(records) == size
            assert not ticket.done()
            lane = transport.snapshot()["lanes"]["futures"]
            assert lane["active_events"] <= lane["active_event_capacity"] == 8
            ticket._resolve()
        _wait(lambda: len(observations) == 12)
        assert [seq for key, seq in observations if key == "A"] == list(range(1, 12))
        assert all(name.startswith("shared-index-events-futures-") for _, _, name in seen)
        _wait(lambda: transport.snapshot()["lanes"]["futures"]["in_flight"] == 0)
        lane = transport.snapshot()["lanes"]["futures"]
        assert lane["microbatch_claims"] == 5
        assert lane["microbatch_events"] == lane["deferred_admissions"] == lane["deferred_resumed"] == 12
        assert lane["microbatch_multi_claims"] == 3 and lane["microbatch_max_size"] == 4
        assert state.snapshot()["durable_admitted_ticks"] == 12
    finally:
        _cleanup(transport, groups)


@pytest.mark.parametrize("synchronous", [False, True])
def test_epoch_change_mid_completion_suppresses_rest_of_durable_group(synchronous):
    entered, release = Event(), Event()
    def callback(event):
        if event.record.ltp == 102:
            entered.set()
            assert release.wait(3)

    state, transport, groups, seen, observations = _pipeline(callback=callback, synchronous=synchronous)
    transport.start()
    try:
        old = time_ns() - 100_000_000_000
        assert transport.enqueue(_record("A", 1, stamp=old+1))
        _wait(lambda: groups["A"])
        for i in range(2, 6):
            assert transport.enqueue(_record("A", i, stamp=old+i))
        groups["A"][0][1]._resolve()
        _wait(lambda: len(groups["A"]) == 2)
        assert len(groups["A"][1][0]) == 4
        groups["A"][1][1]._resolve()
        assert entered.wait(2)
        assert transport.enqueue(_record("A", 6, stamp=old+6, session="process:3:0:2"))
        assert len(groups["A"]) == 2
        release.set()
        _wait(lambda: len(groups["A"]) == 3)
        assert len(groups["A"][2][0]) == 1
        assert [ltp for _, ltp, _ in seen] == [101, 102]
        assert state.snapshot()["journaled_not_live_published_by_reason"]["provider_epoch_retired"] == 3
        groups["A"][2][1]._resolve()
        _wait(lambda: ("A", 6) in observations)
        assert [seq for _, seq in observations] == [1, 2, 6]
        assert state.snapshot()["durable_admitted_ticks"] == 6
        assert transport.snapshot()["lanes"]["futures"]["deferred_fenced"] == (0 if synchronous else 3)
    finally:
        release.set()
        _cleanup(transport, groups)


@pytest.mark.parametrize("synchronous", [False, True])
def test_callback_error_reconciles_remaining_receipts_and_fences_lane(synchronous):
    def callback(event):
        if event.record.ltp == 102:
            raise RuntimeError("synthetic callback fault")

    state, transport, groups, seen, observations = _pipeline(callback=callback, synchronous=synchronous)
    transport.start()
    try:
        old = time_ns() - 100_000_000_000
        assert transport.enqueue(_record("A", 1, stamp=old+1))
        _wait(lambda: groups["A"])
        for i in range(2, 6):
            assert transport.enqueue(_record("A", i, stamp=old+i))
        groups["A"][0][1]._resolve()
        _wait(lambda: len(groups["A"]) == 2)
        groups["A"][1][1]._resolve()
        _wait(lambda: transport.snapshot()["lanes"]["futures"]["in_flight"] == 0)
        assert state.snapshot()["durable_admitted_ticks"] == 5
        assert state.snapshot()["journaled_not_live_published_by_reason"]["lane_handler_failed"] == 3
        lane = transport.snapshot()["lanes"]["futures"]
        assert lane["status"] == "DEGRADED_HANDLER"
        assert lane["handler_errors"] == 1 and lane["handler_failure_discarded"] == 3
        assert lane["local_delivery_loss_events"] == 4
        assert [ltp for _, ltp, _ in seen] == [101, 102]
    finally:
        _cleanup(transport, groups)


@pytest.mark.parametrize("synchronous", [False, True])
def test_recovery_retains_entire_group_until_terminal_ack(synchronous):
    state, transport, groups, _, _ = _pipeline(stall=.03, synchronous=synchronous)
    transport.start()
    try:
        old = time_ns() - 100_000_000_000
        assert transport.enqueue(_record("A", 1, stamp=old+1))
        _wait(lambda: groups["A"])
        for i in range(2, 6):
            assert transport.enqueue(_record("A", i, stamp=old+i))
        groups["A"][0][1]._resolve()
        _wait(lambda: len(groups["A"]) == 2)
        _wait(lambda: transport.snapshot()["lanes"]["futures"]["status"] == "DEGRADED_HANDLER_STALL")
        assert transport.recover_lane("futures", timeout=.02)["status"] == "PENDING_OLD_WORKERS"
        assert transport.snapshot()["lanes"]["futures"]["active_events"] == 4
        groups["A"][1][1]._resolve()
        _wait(lambda: transport.snapshot()["lanes"]["futures"]["in_flight"] == 0)
        assert transport.recover_lane("futures", timeout=1)["status"] == "RECOVERED"
        assert state.snapshot()["journaled_not_live_published_by_reason"]["lane_recovering"] == 4
        assert state.snapshot()["durable_admitted_ticks"] == 5
        assert transport.snapshot()["lanes"]["futures"]["lane_generation"] == 2
    finally:
        _cleanup(transport, groups)


def test_synchronous_backlog_catches_up_fifo_without_releasing_worker_or_early_ack():
    state, transport, groups, seen, observations = _pipeline(synchronous=True, futures_limit=16)
    transport.start()
    try:
        old = time_ns() - 100_000_000_000
        assert transport.enqueue(_record("F", 1, stamp=old+1))
        _wait(lambda: groups["F"])
        for i in range(2, 26):
            assert transport.enqueue(_record("F", i, stamp=old+i))
        # The worker still owns the futures receipt, but the independent
        # options lane can finish. No speculative futures callbacks.
        assert transport.enqueue(_record("O", 1, stamp=old+1, kind=InstrumentType.OPTION))
        _wait(lambda: groups["O"])
        groups["O"][0][1]._resolve()
        _wait(lambda: ("O", 1) in observations)
        assert len(groups["F"]) == 1
        assert not any(symbol == "F" for symbol, _, _ in seen)
        groups["F"][0][1]._resolve()
        for index, size in ((1, 16), (2, 8)):
            _wait(lambda: len(groups["F"]) > index)
            records, ticket = groups["F"][index]
            assert len(records) == size
            assert not ticket.done()
            assert len([item for item in observations if item[0] == "F"]) == (1 if index == 1 else 17)
            snapshot = transport.snapshot()["lanes"]["futures"]
            assert snapshot["active_keys"] == 1
            assert snapshot["active_events"] == size
            assert snapshot["deferred_admissions"] == 0
            ticket._resolve()
        _wait(lambda: len(observations) == 26)
        _wait(lambda: transport.snapshot()["lanes"]["futures"]["in_flight"] == 0)
        assert [seq for key, seq in observations if key == "F"] == list(range(1, 26))
        lane = transport.snapshot()["lanes"]["futures"]
        assert lane["microbatch_max_size"] == 16
        assert lane["microbatch_events"] == 25
        assert lane["deferred_resumed"] == 0
        assert state.snapshot()["durable_admitted_ticks"] == 26
    finally:
        _cleanup(transport, groups)


def test_synchronous_receipt_failure_fences_lane_without_live_publication():
    state, transport, groups, seen, observations = _pipeline(synchronous=True)
    transport.start()
    try:
        assert transport.enqueue(_record("F", 1))
        _wait(lambda: groups["F"])
        groups["F"][0][1]._resolve(RuntimeError("synthetic fsync failure"))
        _wait(lambda: transport.snapshot()["lanes"]["futures"]["status"] == "DEGRADED_HANDLER")
        assert not seen and not observations
        assert state.snapshot()["durable_admitted_ticks"] == 0
        assert state.durable_admission_failed()
    finally:
        _cleanup(transport, groups)


def test_microbatch_config_requires_bounded_continuation():
    limits = {"spot": 2, "options": 2, "futures": 2}
    with pytest.raises(ValueError, match="continuation"):
        SharedIndexEventTransport(_forbidden, batch_handler=_forbidden, microbatch_limits=limits)
    with pytest.raises(ValueError, match="between 2 and 8"):
        SharedIndexEventTransport(_forbidden, keyed_dispatch=True, continuation_limits={"spot":4,"options":4,"futures":4},
                                  batch_handler=_forbidden, microbatch_limits={**limits,"options":9})


def test_common_coarse_timestamp_advancing_sequence_never_copies_history(monkeypatch):
    groups = []
    def submit(records):
        receipt = AdmissionTicket()
        groups.append((records, receipt))
        return receipt

    state = SharedIndexMarketDataState(admit=_forbidden, submit_admission=_forbidden, submit_batch_admission=submit)
    stamp = time_ns() - 600_000_000_000
    records = tuple(_record("COARSE", seq, stamp=stamp) for seq in range(1, 9))
    # Any invocation of the history-copy class constructor during preflight
    # would fail. Applying the real state after ACK can allocate histories.
    import app.market_data.shared_index_market_data_state as module
    with monkeypatch.context() as patch:
        patch.setattr(module, "deque", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("unneeded shadow copy")))
        result = state.begin_batch(records)
    assert isinstance(result, DeferredBatchAdmission)
    assert result.admitted == (True,) * 8
    assert groups[0][0] == records
    result.ticket._resolve()
    assert all(result.resume_one(i, None) for i in range(8))
    assert state.snapshot()["accepted_ticks"] == 8


@pytest.mark.parametrize("lane,kind", [("futures", InstrumentType.FUTURE), ("options", InstrumentType.OPTION)])
def test_backlog_drains_larger_fifo_prefix_without_waiting_or_early_ack(lane, kind):
    from app.market_data.shared_index_event_transport import PRODUCTION_MICROBATCH_LIMITS
    state, transport, groups, seen, observed = _pipeline(
        limit=PRODUCTION_MICROBATCH_LIMITS["options"],
        futures_limit=PRODUCTION_MICROBATCH_LIMITS["futures"])
    limit = PRODUCTION_MICROBATCH_LIMITS[lane]
    transport.start()
    try:
        stamp = time_ns() - 100_000_000_000
        assert transport.enqueue(_record("A", 1, stamp=stamp+1, kind=kind))
        _wait(lambda: groups["A"])
        for seq in range(2, 32):
            assert transport.enqueue(_record("A", seq, stamp=stamp+seq, kind=kind))
        assert not seen and len(groups["A"]) == 1
        groups["A"][0][1]._resolve()
        for index, start in enumerate(range(2, 32, limit), start=1):
            expected = list(range(start, min(32, start + limit)))
            _wait(lambda: len(groups["A"]) > index)
            records, ticket = groups["A"][index]
            assert [r.provider_sequence_number for r in records] == expected
            assert all(seq < expected[0] for _, seq in observed)
            ticket._resolve()
        _wait(lambda: len(observed) == 31)
        assert [seq for _, seq in observed] == list(range(1, 32))
        assert state.snapshot()["durable_admitted_ticks"] == 31
        assert transport.snapshot()["lanes"][lane]["microbatch_max_size"] == limit
    finally:
        _cleanup(transport, groups)


def test_state_and_transport_reject_oversized_microbatches():
    state = SharedIndexMarketDataState(admit=_forbidden, submit_admission=_forbidden, submit_batch_admission=_forbidden)
    with pytest.raises(ValueError, match="1..16"):
        state.begin_batch(tuple(_record("A", i) for i in range(1, 18)))
    with pytest.raises(ValueError, match="1..8"):
        state.begin_batch(tuple(_record("A", i, kind=InstrumentType.OPTION) for i in range(1, 10)))
    with pytest.raises(ValueError, match="futures: 2 and 16"):
        SharedIndexEventTransport(_forbidden, keyed_dispatch=True,
            continuation_limits={"spot":4,"options":4,"futures":4},
            batch_handler=_forbidden, microbatch_limits={"spot":8,"options":8,"futures":17})


def test_production_option_burst_reserve_and_catchup_preserve_durable_fifo():
    from app.market_data.shared_index_event_transport import (
        PRODUCTION_PARTITION_COUNTS, PRODUCTION_CONTINUATION_LIMITS,
        PRODUCTION_MICROBATCH_LIMITS,
    )

    first = AdmissionTicket()
    submitted, seen = [], []

    def submit(records):
        submitted.append((records[0].symbol, len(records)))
        if records[0].symbol == "BURST" and records[0].provider_sequence_number == 1:
            return first
        ticket = AdmissionTicket()
        ticket._resolve()
        return ticket

    state = SharedIndexMarketDataState(
        admit=_forbidden, submit_admission=_forbidden, submit_batch_admission=submit,
        observe=lambda record: seen.append((record.symbol, record.provider_sequence_number)),
    )
    transport = SharedIndexEventTransport(
        _forbidden, keyed_dispatch=True, partition_counts=PRODUCTION_PARTITION_COUNTS,
        continuation_limits=PRODUCTION_CONTINUATION_LIMITS,
        batch_handler=lambda events: state.begin_batch(tuple(event.record for event in events)),
        microbatch_limits=PRODUCTION_MICROBATCH_LIMITS,
    )
    stamp = time_ns()
    transport.start()
    try:
        assert transport.enqueue(_record("BURST", 1, kind=InstrumentType.OPTION, stamp=stamp))
        _wait(lambda: transport.snapshot()["lanes"]["options"]["deferred_in_flight"] == 1)
        # One unresolved durable receipt holds this key, not the other lanes.
        for sequence in range(2, 6146):
            assert transport.enqueue(_record("BURST", sequence, kind=InstrumentType.OPTION, stamp=stamp))
        assert not transport.enqueue(_record("BURST", 6146, kind=InstrumentType.OPTION, stamp=stamp))
        lanes = transport.snapshot()["lanes"]
        options = lanes["options"]
        assert options["queue_depth"] == options["queue_capacity"] == 6144
        assert options["nominal_queue_capacity"] == 2048
        assert options["queue_reserve_capacity"] == 4096
        assert options["queue_reserve_depth"] == options["queue_reserve_high_watermark"] == 4096
        assert options["local_delivery_loss_events"] == 1
        assert lanes["spot"]["queue_capacity"] == lanes["futures"]["queue_capacity"] == 2048
        assert not seen
        assert transport.enqueue(_record("FUT", 1, stamp=stamp))
        _wait(lambda: ("FUT", 1) in seen)
        assert [key for key, _ in seen] == ["FUT"]
        sleep(.01)
        first._resolve()
        _wait(lambda: len(seen) == 6146, timeout=15)
        assert [seq for key, seq in seen if key == "BURST"] == list(range(1, 6146))
        assert state.snapshot()["durable_admitted_ticks"] == 6146
        lanes = transport.snapshot()["lanes"]
        options = lanes["options"]
        assert options["queue_depth"] == 0
        assert options["catchup_claims"] > 0
        assert max(size for key, size in submitted if key == "BURST") == 16
        assert options["local_delivery_loss_events"] == 1
    finally:
        if not first.done():
            first._resolve()
        assert transport.stop(timeout=10)


@pytest.mark.parametrize("synchronous", [True, False])
def test_options_stall_keeps_both_core_lanes_batched_fifo_and_durable_before_publication(synchronous):
    """Exercise both deployed scheduling profiles without timing disk I/O."""
    state, transport, groups, seen, _ = _pipeline(
        synchronous=synchronous, stall=.03, limit=8, futures_limit=16)
    transport.start()
    try:
        old = time_ns() - 100_000_000_000
        def event(key, seq, kind):
            return _record(key, seq, stamp=old+seq, kind=kind)
        assert transport.enqueue(event("O", 1, InstrumentType.OPTION))
        _wait(lambda: groups["O"])
        for seq in (2, 3):
            assert transport.enqueue(event("O", seq, InstrumentType.OPTION))
        _wait(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_HANDLER_STALL")
        initial = transport.snapshot()["lanes"]
        assert transport.recover_lane("options", timeout=.01)["status"] == "PENDING_OLD_WORKERS"
        assert not transport.enqueue(event("O", 4, InstrumentType.OPTION))

        for key, kind in (("S", InstrumentType.INDEX), ("F", InstrumentType.FUTURE)):
            assert transport.enqueue(event(key, 1, kind))
            _wait(lambda: groups[key])
            for seq in range(2, 18):
                assert transport.enqueue(event(key, seq, kind))
        assert not seen  # no successful durable receipts yet
        for key in ("S", "F"):
            groups[key][0][1]._resolve()

        # The held options receipt is still pending; neither healthy key
        # can publish or release its next group before its own receipt.
        for key, sizes in (("S", (8, 8)), ("F", (16,))):
            total = 1
            for index, size in enumerate(sizes, 1):
                _wait(lambda: len(groups[key]) > index)
                records, ticket = groups[key][index]
                assert len(records) == size and not ticket.done()
                assert [ltp for symbol, ltp, _ in seen if symbol == key] == list(range(101, 101+total))
                ticket._resolve()
                total += size
        _wait(lambda: len(seen) == 34)
        assert not groups["O"][0][1].done()
        assert all([ltp for symbol, ltp, _ in seen if symbol == key] == list(range(101, 118))
                   for key in ("S", "F"))
        assert all(symbol != "O" for symbol, _, _ in seen)
        lanes = transport.snapshot()["lanes"]
        for lane in ("spot", "futures"):
            assert lanes[lane]["lane_generation"] == initial[lane]["lane_generation"]
            assert lanes[lane]["local_delivery_loss_events"] == 0
        assert lanes["spot"]["microbatch_max_size"] == 8
        assert lanes["futures"]["microbatch_max_size"] == 16
        assert state.snapshot()["durable_admitted_ticks"] == 34

        groups["O"][0][1]._resolve()
        _wait(lambda: transport.snapshot()["lanes"]["options"]["in_flight"] == 0)
        assert transport.recover_lane("options", timeout=1)["status"] == "RECOVERED"
        assert state.snapshot()["durable_admitted_ticks"] == 35
        assert state.snapshot()["journaled_not_live_published_by_reason"]["lane_recovering"] == 1
        assert transport.snapshot()["lanes"]["options"]["local_delivery_loss_events"] == 4
        assert not any(symbol == "O" for symbol, _, _ in seen)
    finally:
        _cleanup(transport, groups)
