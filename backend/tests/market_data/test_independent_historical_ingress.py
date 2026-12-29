from __future__ import annotations

from threading import Event
from time import monotonic, sleep

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.independent_historical_ingress import IndependentHistoricalIngress
from app.market_data.shared_index_admission_continuation import AdmissionTicket
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState


def _make_record(token: int, seq: int) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", str(token)),
        symbol="NIFTY",
        instrument_type=InstrumentType.OPTION,
        timestamp_ns=1_700_000_000_000_000_000 + seq * 1_000_000,
        ltp=100.0 + seq,
        volume=100 + seq,
        oi=5000 + seq,
        option_type=OptionType.CALL,
        strike=24000.0,
        received_at_wall_ns=1_700_000_000_000_000_000 + seq * 1_000_000,
    )


def test_independent_ingress_spills_to_disk_on_saturation_and_preserves_fifo(tmp_path):
    gate = Event()
    committed: list[int] = []

    def submit_batch(records):
        gate.wait(timeout=5.0)
        for rec in records:
            committed.append(int(rec.ltp - 100.0))
        ticket = AdmissionTicket()
        ticket._settle()
        return ticket

    ingress = IndependentHistoricalIngress(
        submit_batch_admission=submit_batch,
        overflow_spool_path=str(tmp_path / "overflow.spool"),
        memory_capacity=4,
        max_batch=8,
        batch_wait_seconds=0.002,
        max_inflight_batches=1,
    )
    ingress.start()
    try:
        total = 40
        for i in range(total):
            assert ingress.enqueue(_make_record(2000 + (i % 5), i)) is True

        snap_during_stall = ingress.snapshot()
        assert snap_during_stall["overflow_spilled"] > 0

        gate.set()
        assert ingress.flush(timeout=10.0) is True
        assert committed == list(range(total))
        snap_after = ingress.snapshot()
        assert snap_after["enqueued"] == total
        assert snap_after["admitted"] == total
        assert snap_after["overflow_replayed"] == snap_after["overflow_spilled"]
        assert snap_after["overflow_rejected"] == 0
    finally:
        gate.set()
        ingress.stop(timeout=5.0)


def test_independent_ingress_disk_exhaustion_fails_closed_without_blocking_live_state(tmp_path):
    gate = Event()

    def stalled_submit(records):
        gate.wait(timeout=5.0)
        ticket = AdmissionTicket()
        ticket._settle()
        return ticket

    ingress = IndependentHistoricalIngress(
        submit_batch_admission=stalled_submit,
        overflow_spool_path=str(tmp_path / "tiny_overflow.spool"),
        memory_capacity=2,
        max_batch=2,
        batch_wait_seconds=0.002,
        max_inflight_batches=1,
        overflow_max_bytes=1024,
    )
    state = SharedIndexMarketDataState(
        admit=lambda rec: (True, None),
        decouple_live_from_durable=True,
        historical_ingress=ingress,
    )
    ingress.start()
    try:
        # Even when historical sink is stalled and tiny overflow disk fills up,
        # live state.on_record() must remain non-blocking and update latest cache.
        started = monotonic()
        for i in range(30):
            rec = _make_record(2100 + (i % 3), i)
            assert state.on_record(rec) is True
        elapsed = monotonic() - started
        assert elapsed < 0.5

        snap = ingress.snapshot()
        assert snap["overflow_rejected"] > 0
        assert snap["failed"] is True
        assert snap["last_error"] is not None
        assert state.latest("NFO:NFO:2100") is not None
    finally:
        gate.set()
        ingress.stop(timeout=5.0)


def test_decoupled_live_path_does_not_wait_for_slow_recorder(tmp_path):
    recorder_started = Event()
    release_recorder = Event()
    recorded: list[int] = []

    def slow_submit(records):
        recorder_started.set()
        release_recorder.wait(timeout=5.0)
        for rec in records:
            recorded.append(int(rec.ltp - 100.0))
        ticket = AdmissionTicket()
        ticket._settle()
        return ticket

    ingress = IndependentHistoricalIngress(
        submit_batch_admission=slow_submit,
        overflow_spool_path=str(tmp_path / "slow.spool"),
        memory_capacity=64,
        max_batch=16,
        batch_wait_seconds=0.002,
    )
    state = SharedIndexMarketDataState(
        admit=lambda rec: (True, None),
        decouple_live_from_durable=True,
        historical_ingress=ingress,
    )
    ingress.start()
    try:
        t0 = monotonic()
        for i in range(10):
            assert state.on_record(_make_record(300, i)) is True
        live_elapsed = monotonic() - t0
        assert live_elapsed < 0.2
        assert state.latest("NFO:NFO:300").ltp == 109.0
        assert recorder_started.wait(timeout=2.0) is True
        assert len(recorded) == 0

        release_recorder.set()
        assert ingress.flush(timeout=5.0) is True
        assert recorded == list(range(10))
    finally:
        release_recorder.set()
        ingress.stop(timeout=5.0)
