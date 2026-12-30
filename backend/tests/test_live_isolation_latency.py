"""Real receipt clocks include time before the event transport and consumer queues."""
from time import monotonic, monotonic_ns, sleep, time_ns

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.market_data.shared_index_event_transport import SharedIndexEventTransport


def record(received):
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99926000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=time_ns(), received_at_monotonic_ns=received, ltp=25000.0,
    )


def await_count(snapshot, count_key, expected):
    deadline = monotonic() + 2
    while monotonic() < deadline:
        sample = snapshot()
        if sample[count_key] >= expected:
            return sample
        sleep(.005)
    raise AssertionError(snapshot())


def test_transport_counts_old_and_unavailable_receipt_clocks():
    transport = SharedIndexEventTransport(lambda _: True, capacity_per_lane=16)
    transport.start()
    try:
        assert transport.enqueue(record(monotonic_ns() - 600_000_000))
        assert transport.enqueue(record(None))
        sample = await_count(lambda: transport.snapshot()["lanes"]["spot"], "processed", 2)
        assert sample["ingress_to_handler_completion_count"] == 1
        assert sample["ingress_to_handler_completion_over_500ms"] == 1
        assert sample["ingress_to_handler_completion_max_ns"] >= 600_000_000
        assert sample["ingress_to_handler_completion_clock_unavailable"] == 1
        assert sample["ingress_to_handler_completion_p99_ms"] >= 600
    finally:
        assert transport.stop()


def test_scanner_consumer_counts_end_to_end_lag_and_missing_clock():
    hub = SharedIndexConsumerHub(default_capacity=16)
    hub.register("scanner", lambda _: None)
    hub.start()
    try:
        assert hub.publish(record(monotonic_ns() - 600_000_000))["scanner"]
        assert hub.publish(record(None))["scanner"]
        sample = await_count(lambda: hub.snapshot()["consumers"]["scanner"], "processed", 2)
        assert sample["live_receive_to_callback_count"] == 1
        assert sample["live_receive_to_callback_over_500ms"] == 1
        assert sample["live_receive_to_callback_max_ns"] >= 600_000_000
        assert sample["live_receive_to_callback_clock_unavailable"] == 1
    finally:
        assert hub.stop()


def test_iv_spool_preflight_requires_nonpartial_exact_identity_and_creates_nothing(tmp_path):
    import sqlite3
    from app.scanner.iv_skew_flip.native_iv_preflight import inspect_spool_rollout

    path = tmp_path / "destination.sqlite"
    spool = tmp_path / "spool"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE iv_option_observations (token TEXT, source_timestamp_ns INTEGER)")
        connection.execute("CREATE UNIQUE INDEX partial_identity ON iv_option_observations(token, source_timestamp_ns) WHERE token IS NOT NULL")
        assert not inspect_spool_rollout(path, spool)["source_unique_index"]
        connection.execute("CREATE UNIQUE INDEX full_identity ON iv_option_observations(token, source_timestamp_ns)")
    result = inspect_spool_rollout(path, spool)
    assert result["source_unique_index"]
    assert not spool.exists()
    assert not inspect_spool_rollout(path, tmp_path)["spool_rollout_ready"]


def test_microbatch_counts_every_record_only_after_durable_receipt():
    from threading import Event
    from app.market_data.shared_index_admission_continuation import AdmissionTicket, DeferredBatchAdmission

    first_receipt, entered = AdmissionTicket(), Event()
    receipts = []

    def batch_handler(events):
        ticket = first_receipt if not receipts else AdmissionTicket()
        receipts.append(ticket)
        if ticket is first_receipt:
            entered.set()
        else:
            ticket._resolve()
        return DeferredBatchAdmission(ticket, (True,) * len(events), lambda _, fence: fence is None)

    limits = dict.fromkeys(("spot", "options", "futures"), 4)
    transport = SharedIndexEventTransport(
        lambda _: True, capacity_per_lane=16, partitions_per_lane=1, keyed_dispatch=True,
        continuation_limits=limits, microbatch_limits=limits, batch_handler=batch_handler,
    )
    transport.start()
    try:
        assert transport.enqueue(record(monotonic_ns() - 600_000_000))
        assert entered.wait(1)
        # Same key stays fenced by its pending receipt. The subsequent
        # already queued records form a same-key microbatch after ACK.
        assert transport.enqueue(record(monotonic_ns() - 600_000_000))
        assert transport.enqueue(record(monotonic_ns() - 600_000_000))
        sample = transport.snapshot()["lanes"]["spot"]
        assert sample["ingress_to_handler_completion_count"] == 0
        first_receipt._resolve()
        sample = await_count(lambda: transport.snapshot()["lanes"]["spot"], "processed", 3)
        assert sample["microbatch_max_size"] >= 2
        assert sample["ingress_to_handler_completion_count"] == 3
        assert sample["ingress_to_handler_completion_over_500ms"] == 3
    finally:
        if not first_receipt.done():
            first_receipt._resolve()
        assert transport.stop()
