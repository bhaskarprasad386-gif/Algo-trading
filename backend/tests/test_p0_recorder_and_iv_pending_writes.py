"""Production-path regression: validated primary ingress and durable IV writes."""
from dataclasses import replace
from threading import Event
from time import monotonic, sleep
import sqlite3
from unittest.mock import Mock
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.database import Base
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_event_transport import SharedIndexEventTransport, TransportAdmission
from app.market_data.shared_index_recovery_controller import recover_shared_index_recorder
from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent, IVEarlyEntryCooldown
from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox
from app.scanner.iv_skew_flip.alerts.async_persistence import AsyncIVAlertPersistence
from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
from app.scanner.iv_skew_flip.alerts.store import AlertCooldownStore
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool


def eventually(predicate, timeout=5):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return
        sleep(.02)
    assert predicate()


@pytest.mark.parametrize("recovered", [True, False])
def test_recorder_restart_rechecks_actual_health(recovered):
    journal = Mock()
    journal.recorder_snapshot.side_effect = [
        {"failed": True, "running": False},
        {"failed": not recovered, "running": recovered},
    ]
    journal.retry_spool_recorder.return_value = True
    assert recover_shared_index_recorder(journal) == (not recovered, True)
    assert journal.recorder_snapshot.call_count == 2


def test_intentionally_disabled_recorder_does_not_block_cold_start():
    journal = Mock()
    journal.recorder_snapshot.return_value = {"enabled": False}
    assert recover_shared_index_recorder(journal) == (False, False)
    journal.retry_spool_recorder.assert_not_called()


def test_primary_sequence_gate_cannot_be_bypassed_by_recorder_fence():
    events = []
    transport = SharedIndexEventTransport(lambda _: True, capacity_per_lane=16,
                                          on_live_ingress=events.append)
    transport.start()
    stamp = 1_800_000_000_000_000_000
    rec = MarketDataRecord(
        InstrumentKey("NFO", "NFO", "1"), "NIFTY_TEST_CE", InstrumentType.OPTION,
        stamp, exchange_timestamp_ns=stamp, provider_sequence_number=10,
        provider_session_id="worker:3:2:2", ltp=100.0, underlying="NIFTY",
        expiry="2027-01-05", strike=25000.0, option_type=OptionType.CALL,
    )
    try:
        with transport._lock:
            transport._handler_failed.add("options")
        def offer(record):
            assert transport.enqueue_result(record, owner_generation=1) is TransportAdmission.LANE_FENCED
        offer(rec)
        offer(rec)  # exact duplicate
        offer(replace(rec, ltp=101.0))  # conflicting duplicate
        offer(replace(rec, provider_sequence_number=9))  # out of order
        offer(replace(rec, provider_session_id="worker:3:2:1", provider_sequence_number=50))
        offer(replace(rec, provider_sequence_number=11))
        offer(replace(rec, provider_sequence_number=13))  # explicit gap, never admitted as valid
        assert [event.sequence_status for event in events] == ["BASELINE", "CONTIGUOUS", "GAP"]
        assert [event.provider_sequence_number for event in events] == [10, 11, 13]
    finally:
        transport.stop()


def candidate(strike=25000., stamp=1_800_000_000_000_000_000):
    return AlertCandidate("IV_VOLUME_MOMENTUM", "NIFTY", "2027-01-05",
                          strike, "BULLISH", "CE", AlertState.EARLY_ENTRY,
                          stamp, 25001., 105., .25, 3., "test")



def test_record_receipt_does_not_claim_queue_admission_is_durable(tmp_path):
    lane = AsyncIVAlertPersistence(tmp_path / "pending.db", Mock(), lambda *args: None)
    lane.start()
    try:
        receipt = lane.record(candidate())
        assert receipt == {
            "accepted": False,
            "durable": False,
            "admission": "VOLATILE_QUEUE",
            "reason": "PERSISTENCE_VOLATILE_PENDING",
        }
    finally:
        assert lane.stop(timeout=5)

def make_store(path):
    engine = create_engine("sqlite:///" + str(path), connect_args={"timeout": .1})
    Base.metadata.create_all(engine, tables=[
        IVEarlyEntryAlertEvent.__table__, IVEarlyEntryCooldown.__table__,
        IVEarlyEntryNotificationOutbox.__table__,
    ])
    return AlertCooldownStore(sessionmaker(bind=engine, expire_on_commit=False))


def test_locked_destination_does_not_block_live_and_shutdown_keeps_fifo(tmp_path):
    path = tmp_path / "main.db"
    store = make_store(path)
    receipts = []
    lane = AsyncIVAlertPersistence(tmp_path / "pending.db", store, lambda *args: None,
                                  on_committed=lambda *args: receipts.append(args))
    lock = sqlite3.connect(path, timeout=.1)
    lock.execute("BEGIN IMMEDIATE")
    lane.start()
    try:
        started = monotonic()
        assert lane.record(candidate())["reason"] == "PERSISTENCE_VOLATILE_PENDING"
        assert monotonic() - started < .5
        assert lane.latest(underlying="NIFTY") == []
        eventually(lambda: lane.health()["staged"] == 1)
        eventually(lambda: lane.health()["destination_errors"] > 0)
        assert DurableIVSpool(tmp_path / "pending.db").pending_count() == 1
        assert not lane.stop(timeout=.05)
        assert receipts == []
    finally:
        lock.rollback()
        lock.close()
        assert lane.stop(timeout=8)
    assert len(receipts) == 1 and receipts[0][1]["accepted"]
    with store.session_factory() as session:
        assert session.query(IVEarlyEntryAlertEvent).count() == 1
        assert session.query(IVEarlyEntryNotificationOutbox).count() == 1
    assert lane.health()["durable_pending"] == 0


def test_commit_before_ack_retry_is_idempotent(tmp_path):
    store = make_store(tmp_path / "main.db")
    ack_failed = Event()
    class FailFirstAck(DurableIVSpool):
        def acknowledge(self, row_ids):
            if not ack_failed.is_set():
                ack_failed.set()
                raise sqlite3.OperationalError("injected after commit")
            return super().acknowledge(row_ids)
    lane = AsyncIVAlertPersistence(tmp_path / "spool.db", store, lambda *args: None,
                                  spool_factory=FailFirstAck)
    lane.start()
    try:
        assert lane.record(candidate())["reason"] == "PERSISTENCE_VOLATILE_PENDING"
        eventually(lambda: ack_failed.is_set())
        eventually(lambda: lane.health()["materialized"] == 1)
    finally:
        assert lane.stop(timeout=8)
    with store.session_factory() as session:
        assert session.query(IVEarlyEntryAlertEvent).count() == 1
        assert session.query(IVEarlyEntryNotificationOutbox).count() == 1


def test_bounded_ingress_explicit_refusal_and_retained_accepted_fifo(tmp_path):
    entered, release = Event(), Event()
    class PausedSpool(DurableIVSpool):
        def append(self, identity, payload):
            entered.set()
            assert release.wait(8)
            return super().append(identity, payload)
    store = make_store(tmp_path / "main.db")
    lane = AsyncIVAlertPersistence(tmp_path / "pending.db", store, lambda *args: None,
                                  capacity=1, spool_factory=PausedSpool)
    lane.start()
    try:
        assert lane.record(candidate())["reason"] == "PERSISTENCE_VOLATILE_PENDING"
        assert entered.wait(4)
        assert lane.record(candidate(25050.))["reason"] == "PERSISTENCE_VOLATILE_PENDING"
        assert lane.record(candidate(25100.))["reason"] == "PERSISTENCE_QUEUE_FULL"
        assert lane.health()["rejected"] == 1
        assert not lane.stop(timeout=.05)
    finally:
        release.set()
        assert lane.stop(timeout=8)
    assert lane.health()["accepted"] == lane.health()["materialized"] == 2
    # Same-direction cooldown policy may suppress a second outbox; both admitted
    # operations nevertheless run through the original store in FIFO order.
    assert lane.health()["durable_pending"] == 0


def test_recorder_only_gap_never_requests_broker_resubscribe():
    live, durable, gap_requests = [], [], []
    def handler(event):
        durable.append(event)
        return True
    transport = SharedIndexEventTransport(handler, capacity_per_lane=16,
        on_live_ingress=live.append,
        on_sequence_gap=lambda *args, **kwargs: gap_requests.append(kwargs))
    transport.start()
    stamp = 1_800_000_000_000_000_000
    record = MarketDataRecord(
        InstrumentKey("NFO", "NFO", "1"), "NIFTY_TEST_CE", InstrumentType.OPTION,
        stamp, exchange_timestamp_ns=stamp, provider_sequence_number=10,
        provider_session_id="worker:3:2:1", ltp=100., underlying="NIFTY",
        expiry="2027-01-05", strike=25000., option_type=OptionType.CALL)
    try:
        assert transport.enqueue_result(record) is TransportAdmission.ACCEPTED
        eventually(lambda: len(durable) == 1)
        with transport._lock:
            transport._handler_failed.add("options")
        for seq in (11, 12):
            assert transport.enqueue_result(replace(record, provider_sequence_number=seq)) is TransportAdmission.LANE_FENCED
        assert transport.recover_lane("options", timeout=2)["status"] == "RECOVERED"
        assert transport.enqueue_result(replace(record, provider_sequence_number=13)) is TransportAdmission.ACCEPTED
        eventually(lambda: len(durable) == 2)
        assert durable[-1].sequence_status == "CONTIGUOUS"
        assert not gap_requests
        assert transport._metrics["options"]["durable_only_sequence_gaps"] == 1
        # A real wire gap still requests the established broker recovery.
        assert transport.enqueue_result(replace(record, provider_sequence_number=15)) is TransportAdmission.ACCEPTED
        eventually(lambda: len(gap_requests) == 1)
        assert gap_requests[0]["previous_sequence"] == 13
        assert gap_requests[0]["current_sequence"] == 15
        with transport._lock:
            transport._handler_failed.add("options")
        # Observe the new epoch only on the primary side.
        assert transport.enqueue_result(replace(record, provider_session_id="worker:3:2:2",
            provider_sequence_number=1)) is TransportAdmission.LANE_FENCED
        assert transport.recover_lane("options", timeout=2)["status"] == "RECOVERED"
        # The durable cursor still has epoch 1, but it cannot readmit it.
        assert transport.enqueue_result(replace(record, provider_sequence_number=16)) is TransportAdmission.REJECTED
        assert transport.enqueue_result(replace(record, provider_session_id="worker:3:2:2",
            provider_sequence_number=2)) is TransportAdmission.ACCEPTED
        eventually(lambda: len(durable) == 4)
        assert durable[-1].provider_session_id == "worker:3:2:2"
    finally:
        transport.stop()
