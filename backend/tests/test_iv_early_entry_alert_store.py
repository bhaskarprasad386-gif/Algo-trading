from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, Lock
from datetime import datetime
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.core.database import Base
from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent, IVEarlyEntryCooldown
from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox
from app.scanner.iv_skew_flip.alerts.notifications import (
    AmbiguousDeliveryError, TelegramRateLimitError, TelegramRejectedError,
    TelegramOutboxWorker,
)
from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
from app.scanner.iv_skew_flip.alerts.store import AlertCooldownStore


def make_store():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine, tables=[
        IVEarlyEntryAlertEvent.__table__, IVEarlyEntryCooldown.__table__,
        IVEarlyEntryNotificationOutbox.__table__,
    ])
    return AlertCooldownStore(sessionmaker(bind=engine, expire_on_commit=False))


def candidate(ts=1_800_000_000_000_000_000, strike=25000.0):
    return AlertCandidate(
        "IV_VOLUME_MOMENTUM", "NIFTY", "2026-11-19", strike,
        "BULLISH", "CE", AlertState.EARLY_ENTRY, ts, 25001.0,
        105.0, 0.25, 3.0, "test early entry",
    )


def test_cooldown_persists_and_blocks_duplicate_signal():
    store = make_store()
    first = store.record(candidate())
    second = store.record(candidate(first_ts := 1_800_000_000_500_000_000))
    assert first["accepted"] is True
    assert second["accepted"] is False
    assert second["reason"] == "DUPLICATE_SETUP"
    assert len(store.latest()) == 1


def test_cooldown_isolated_by_expiry_and_direction():
    store = make_store()
    assert store.record(candidate())["accepted"] is True
    other = candidate()
    other = AlertCandidate(
        other.strategy, other.underlying, "2026-11-26", other.strike,
        "BEARISH", "PE", other.state, other.observed_at_ns,
        other.spot, other.premium, other.iv_change_points,
        other.volume_ratio, other.reason,
    )
    assert store.record(other)["accepted"] is True


def test_delivery_status_is_persisted():
    store = make_store()
    result = store.record(candidate())
    assert store.mark_delivery(result["event_id"], "FAILED") is True
    assert store.latest()[0]["delivery_status"] == "FAILED"


def test_alert_history_cursor_keeps_timestamp_and_id_order_without_duplicates():
    store = make_store()
    base = 1_800_000_000_000_000_000
    first = store.record(candidate(base, 25000.0))
    second = store.record(candidate(base + 1_000_000_000, 25050.0))
    third = store.record(candidate(base + 1_000_000_000, 25100.0))
    # Force equal source timestamps to verify the ID tie-breaker.
    session = store.session_factory()
    try:
        row = session.get(IVEarlyEntryAlertEvent, third["event_id"])
        row.observed_at_ns = base + 1_000_000_000
        session.commit()
    finally:
        session.close()

    page_one = store.latest(limit=2)
    assert [row["id"] for row in page_one] == [third["event_id"], second["event_id"]]
    cursor = page_one[-1]
    page_two = store.latest(
        limit=2,
        before_observed_at_ns=cursor["observed_at_ns"],
        before_id=cursor["id"],
    )
    assert [row["id"] for row in page_two] == [first["event_id"]]
    assert set(row["id"] for row in page_one).isdisjoint(row["id"] for row in page_two)


def test_alert_history_cursor_requires_both_fields():
    store = make_store()
    try:
        store.latest(limit=10, before_id=1)
    except ValueError as exc:
        assert "both cursor fields" in str(exc)
    else:
        raise AssertionError("partial cursor must be rejected")



def test_lifecycle_transition_is_idempotent_and_keeps_delivery_status():
    store = make_store()
    result = store.record(candidate())
    assert store.transition(result["event_id"], AlertState.INVALIDATED, reason="PRICE_STRUCTURE_BROKE")
    assert not store.transition(result["event_id"], AlertState.EXPIRED, reason="LATE_DUPLICATE")
    latest = store.latest()[0]
    assert latest["state"] == "INVALIDATED"
    assert latest["reason"] == "PRICE_STRUCTURE_BROKE"
    assert latest["delivery_status"] == "SKIPPED"



def test_expiry_parser_accepts_universe_supported_formats():
    assert AlertCooldownStore._parse_expiry_day("2026-11-19").isoformat() == "2026-11-19"
    assert AlertCooldownStore._parse_expiry_day("19NOV2026").isoformat() == "2026-11-19"
    assert AlertCooldownStore._parse_expiry_day("19-NOV-2026").isoformat() == "2026-11-19"


def test_malformed_expiry_fails_closed_and_cancels_queued_notification():
    store = make_store()
    result = store.record(candidate())
    session = store.session_factory()
    try:
        row = session.get(IVEarlyEntryAlertEvent, result["event_id"])
        row.expiry = "NOT-A-REAL-EXPIRY"
        session.commit()
    finally:
        session.close()

    now = datetime(2026, 11, 12, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    assert store.expire_session_alerts(now=now) == 1
    latest = store.latest()[0]
    assert latest["state"] == "EXPIRED"
    assert latest["reason"] == "INVALID_EXPIRY_FORMAT"
    assert latest["delivery_status"] == "SKIPPED"
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "SKIPPED"
    finally:
        session.close()


def test_previous_session_alert_expires_on_next_morning_and_cancels_queue():
    store = make_store()
    observed = datetime(2026, 11, 11, 14, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    old_candidate = candidate(int(observed.timestamp() * 1_000_000_000))
    result = store.record(old_candidate)

    next_morning = datetime(2026, 11, 12, 9, 20, tzinfo=ZoneInfo("Asia/Kolkata"))
    assert store.expire_session_alerts(now=next_morning) == 1
    latest = store.latest()[0]
    assert latest["state"] == "EXPIRED"
    assert latest["reason"] == "PRIOR_SESSION_ALERT"
    assert latest["delivery_status"] == "SKIPPED"

    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "SKIPPED"
    finally:
        session.close()


def test_active_alert_is_not_expired_by_fixed_clock_time():
    store = make_store()
    store.record(candidate())
    after_market_clock = datetime(2026, 11, 12, 15, 6, tzinfo=ZoneInfo("Asia/Kolkata"))
    assert store.expire_session_alerts(now=after_market_clock) == 0
    assert store.latest()[0]["state"] == "EARLY_ENTRY"



def test_alert_and_telegram_outbox_are_created_atomically():
    store = make_store()
    result = store.record(candidate())
    engine = store.session_factory.kw.get("bind")
    with engine.connect() as conn:
        outbox_count = conn.execute(
            select(func.count()).select_from(IVEarlyEntryNotificationOutbox.__table__)
        ).scalar_one()
    assert result["accepted"] is True
    assert outbox_count == 1


def test_notification_waits_for_configuration_without_fake_sent_status():
    store = make_store()
    result = store.record(candidate())
    worker = TelegramOutboxWorker(store.session_factory)
    waiting = worker.process_one(
        now_ns=candidate().observed_at_ns, sender=None, configured=False,
    )
    assert waiting["status"] == "WAITING_CONFIG"
    assert waiting["underlying"] == candidate().underlying
    assert waiting["event_id"] == result["event_id"]
    assert store.latest()[0]["delivery_status"] == "WAITING_CONFIG"


def test_notification_worker_retries_and_then_marks_sent():
    store = make_store()
    result = store.record(candidate())
    worker = TelegramOutboxWorker(store.session_factory, base_retry_seconds=1)
    def fail(_payload):
        raise TimeoutError("temporary network failure")
    failed = worker.process_one(
        now_ns=candidate().observed_at_ns, sender=fail, configured=True,
    )
    assert failed["status"] == "RETRY"
    sent = []
    retried = worker.process_one(
        now_ns=candidate().observed_at_ns + 6_000_000_000,
        sender=lambda payload: sent.append(payload), configured=True,
    )
    assert retried["status"] == "SENT"
    assert len(sent) == 1
    assert sent[0]["event_id"] == result["event_id"]
    assert store.latest()[0]["delivery_status"] == "SENT"



def test_oi_wall_alert_invalidates_only_when_live_spot_breaches_wall():
    store = make_store()
    base = candidate()
    wall_candidate = AlertCandidate(
        "OI_WALL_REJECTION", "NIFTY", base.expiry, 25000.0,
        "BULLISH", "CE", AlertState.EARLY_ENTRY, base.observed_at_ns,
        25008.0, 105.0, -0.12, None, "support defended",
        {"wall_strike": 25000.0, "wall_option_type": "PE"},
    )
    result = store.record(wall_candidate)
    assert store.invalidate_breached_oi_walls(
        spot=25001.0, observed_at_ns=base.observed_at_ns + 1,
    ) == 0
    assert store.invalidate_breached_oi_walls(
        spot=24999.0, observed_at_ns=base.observed_at_ns + 2,
    ) == 1
    latest = store.latest()[0]
    assert latest["id"] == result["event_id"]
    assert latest["state"] == "INVALIDATED"
    assert latest["reason"] == "OI_WALL_BREACHED_BY_LIVE_SPOT"


def test_notification_worker_marks_expired_in_flight_delivery_uncertain():
    store = make_store()
    result = store.record(candidate())
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).filter_by(
            event_id=result["event_id"]
        ).one()
        row.status = "IN_FLIGHT"
        row.attempts = 1
        row.lease_until_ns = candidate().observed_at_ns + 1_000_000_000
        row.lease_token = "abandoned-worker"
        session.commit()
    finally:
        session.close()

    worker = TelegramOutboxWorker(store.session_factory, lease_seconds=2)
    delivered = []
    recovered = worker.process_one(
        now_ns=candidate().observed_at_ns + 3_000_000_000,
        sender=lambda payload: delivered.append(payload),
        configured=True,
    )
    assert recovered["status"] == "UNCERTAIN"
    assert recovered["underlying"] == candidate().underlying
    assert recovered["event_id"] == result["event_id"]
    assert delivered == []
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "UNCERTAIN"
        assert row.lease_token is None
        assert row.lease_until_ns is None
    finally:
        session.close()
    assert store.latest()[0]["delivery_status"] == "UNCERTAIN"



def test_notification_worker_marks_permanent_telegram_rejection_failed_immediately():
    store = make_store()
    store.record(candidate())
    worker = TelegramOutboxWorker(
        store.session_factory, max_attempts=6, base_retry_seconds=1,
    )

    result = worker.process_one(
        now_ns=candidate().observed_at_ns,
        sender=lambda _payload: (_ for _ in ()).throw(
            TelegramRejectedError("TELEGRAM_API_REJECTED")
        ),
        configured=True,
    )
    assert result["status"] == "FAILED"
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "FAILED"
        assert row.attempts == 1
        assert row.next_attempt_ns == candidate().observed_at_ns
        assert row.lease_token is None
        assert row.lease_until_ns is None
    finally:
        session.close()
    assert store.latest()[0]["delivery_status"] == "FAILED"


def test_notification_worker_reports_terminal_failure_at_attempt_limit():
    store = make_store()
    store.record(candidate())
    worker = TelegramOutboxWorker(
        store.session_factory, max_attempts=1, base_retry_seconds=1,
    )

    def fail(_payload):
        raise TimeoutError("permanent for this attempt")

    result = worker.process_one(
        now_ns=candidate().observed_at_ns,
        sender=fail,
        configured=True,
    )
    assert result["status"] == "FAILED"
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "FAILED"
        assert row.lease_token is None
        assert row.lease_until_ns is None
    finally:
        session.close()
    assert store.latest()[0]["delivery_status"] == "FAILED"


def test_notification_worker_marks_definitive_provider_rejection_failed_without_retry():
    store = make_store()
    store.record(candidate())
    worker = TelegramOutboxWorker(store.session_factory, max_attempts=6)
    result = worker.process_one(
        now_ns=candidate().observed_at_ns,
        sender=lambda _payload: (_ for _ in ()).throw(TelegramRejectedError("TELEGRAM_API_REJECTED")),
        configured=True,
    )
    assert result["status"] == "FAILED"
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "FAILED"
        assert row.attempts == 1
        assert row.last_error == "TELEGRAM_API_REJECTED"
    finally:
        session.close()
    assert store.latest()[0]["delivery_status"] == "FAILED"


def test_expired_worker_cannot_overwrite_newer_lease_owner():
    store = make_store()
    store.record(candidate())
    worker = TelegramOutboxWorker(store.session_factory)

    def sender(_payload):
        # Simulate another worker reclaiming the expired lease while this
        # sender is still running. The new token owns all future transitions.
        session = store.session_factory()
        try:
            row = session.query(IVEarlyEntryNotificationOutbox).one()
            row.lease_token = "new-owner-token"
            row.lease_until_ns = candidate().observed_at_ns + 90_000_000_000
            session.commit()
        finally:
            session.close()

    result = worker.process_one(
        now_ns=candidate().observed_at_ns,
        sender=sender,
        configured=True,
    )
    assert result["status"] == "LEASE_LOST"
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "IN_FLIGHT"
        assert row.lease_token == "new-owner-token"
    finally:
        session.close()
    assert store.latest()[0]["delivery_status"] == "PENDING"



def test_cooldown_claim_is_atomic_across_independent_store_instances(tmp_path):
    database = tmp_path / "concurrent-alerts.sqlite"
    engine_a = create_engine(
        f"sqlite:///{database}",
        connect_args={"check_same_thread": False, "timeout": 10},
    )
    Base.metadata.create_all(engine_a, tables=[
        IVEarlyEntryAlertEvent.__table__, IVEarlyEntryCooldown.__table__,
        IVEarlyEntryNotificationOutbox.__table__,
    ])
    engine_b = create_engine(
        f"sqlite:///{database}",
        connect_args={"check_same_thread": False, "timeout": 10},
    )
    factory_a = sessionmaker(bind=engine_a, expire_on_commit=False)
    factory_b = sessionmaker(bind=engine_b, expire_on_commit=False)
    stores = [AlertCooldownStore(factory_a), AlertCooldownStore(factory_b)]

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda store: store.record(candidate()), stores))

    assert sum(result["accepted"] is True for result in results) == 1
    assert sum(result.get("reason") == "DUPLICATE_SETUP" for result in results) == 1
    session = factory_a()
    try:
        assert session.query(IVEarlyEntryAlertEvent).count() == 1
        assert session.query(IVEarlyEntryCooldown).count() == 1
        assert session.query(IVEarlyEntryNotificationOutbox).count() == 1
    finally:
        session.close()
        engine_a.dispose()
        engine_b.dispose()



def test_first_claim_race_allows_distinct_structural_setups_to_replace(tmp_path):
    database = tmp_path / "concurrent-distinct-setups.sqlite"
    engines = [
        create_engine(
            f"sqlite:///{database}",
            connect_args={"check_same_thread": False, "timeout": 10},
        )
        for _ in range(2)
    ]
    Base.metadata.create_all(engines[0], tables=[
        IVEarlyEntryAlertEvent.__table__, IVEarlyEntryCooldown.__table__,
        IVEarlyEntryNotificationOutbox.__table__,
    ])
    stores = [
        AlertCooldownStore(sessionmaker(bind=engine, expire_on_commit=False))
        for engine in engines
    ]
    barrier = Barrier(2)

    base = candidate()
    def setup(bars):
        return AlertCandidate(
            base.strategy, base.underlying, base.expiry, base.strike,
            base.direction, base.option_type, base.state, base.observed_at_ns,
            base.spot, base.premium, base.iv_change_points, base.volume_ratio,
            base.reason, {"checks": {"history_timestamps_ns": {"spot_bars": bars}}},
        )

    def record_after_start(pair):
        barrier.wait(timeout=5)
        store, candidate_setup = pair
        return store.record(candidate_setup)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(
            record_after_start,
            zip(stores, (
                setup([100 + i for i in range(15)]),
                setup([200 + i for i in range(15)]),
            )),
        ))

    assert all(result["accepted"] is True for result in results)
    session = stores[0].session_factory()
    try:
        assert session.query(IVEarlyEntryAlertEvent).count() == 2
        assert session.query(IVEarlyEntryCooldown).count() == 1
        assert session.query(IVEarlyEntryNotificationOutbox).count() == 2
    finally:
        session.close()
        for engine in engines:
            engine.dispose()


def test_notification_worker_skips_alert_invalidated_before_delivery():
    store = make_store()
    result = store.record(candidate())
    assert store.transition(
        result["event_id"], AlertState.INVALIDATED, reason="PRICE_STRUCTURE_BROKE",
    )
    worker = TelegramOutboxWorker(store.session_factory)
    delivered = []
    # Lifecycle transition atomically cancels the unclaimed outbox row.
    skipped = worker.process_one(
        now_ns=candidate().observed_at_ns + 1_000_000_000,
        sender=lambda payload: delivered.append(payload),
        configured=True,
    )
    assert skipped["processed"] is False
    assert skipped["reason"] == "NO_DUE_NOTIFICATION"
    assert delivered == []
    assert store.latest()[0]["delivery_status"] == "SKIPPED"
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "SKIPPED"
    finally:
        session.close()


def test_waiting_config_clears_lease_and_defers_next_attempt():
    store = make_store()
    store.record(candidate())
    worker = TelegramOutboxWorker(store.session_factory, config_retry_seconds=60)
    now_ns = candidate().observed_at_ns
    waiting = worker.process_one(
        now_ns=now_ns, sender=None, configured=False,
    )
    assert waiting["status"] == "WAITING_CONFIG"
    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.lease_until_ns is None
        assert row.lease_token is None
        assert row.next_attempt_ns == now_ns + 60_000_000_000
    finally:
        session.close()
    not_due = worker.process_one(
        now_ns=now_ns + 30_000_000_000,
        sender=None, configured=False,
    )
    assert not_due["processed"] is False
    assert not_due["reason"] == "NO_DUE_NOTIFICATION"



def test_cooldown_deduplicates_same_contract_across_strategies():
    store = make_store()
    first = store.record(candidate())
    base = candidate(1_800_000_001_000_000_000)
    other_strategy = AlertCandidate(
        "OI_WALL_REJECTION", base.underlying, base.expiry, base.strike,
        base.direction, base.option_type, base.state, base.observed_at_ns,
        base.spot, base.premium, -0.12, None, "same market move via OI wall",
    )
    second = store.record(other_strategy)
    assert first["accepted"] is True
    assert second["accepted"] is False
    assert second["reason"] == "COOLDOWN_ACTIVE"
    assert len(store.latest()) == 1



def test_invalidation_releases_only_its_own_cooldown_for_fresh_signal():
    store = make_store()
    first = store.record(candidate())
    assert first["accepted"] is True
    assert store.transition(
        first["event_id"], AlertState.INVALIDATED, reason="PRICE_STRUCTURE_BROKE",
    )
    fresh = candidate(1_800_000_001_000_000_000)
    second = store.record(fresh)
    assert second["accepted"] is True
    assert len(store.latest()) == 2


def test_late_invalidation_does_not_clear_newer_cooldown_claim():
    store = make_store()
    first = store.record(candidate())
    later = candidate(1_800_000_000_700_000_000)
    # Cooldown is 600s, so the newer claim cannot be recorded yet. Simulate
    # a newer claim at the DB layer to exercise the timestamp ownership guard.
    session = store.session_factory()
    try:
        cooldown = session.get(IVEarlyEntryCooldown, first["cooldown_key"])
        cooldown.last_alert_ns = later.observed_at_ns
        session.commit()
    finally:
        session.close()
    assert store.transition(
        first["event_id"], AlertState.INVALIDATED, reason="LATE_INVALIDATION",
    )
    session = store.session_factory()
    try:
        cooldown = session.get(IVEarlyEntryCooldown, first["cooldown_key"])
        assert cooldown is not None
        assert cooldown.last_alert_ns == later.observed_at_ns
    finally:
        session.close()



def test_distinct_strikes_can_each_emit_a_valid_alert_in_same_window():
    store = make_store()
    first = store.record(candidate())
    base = candidate()
    second_candidate = AlertCandidate(
        base.strategy, base.underlying, base.expiry, 25050.0,
        base.direction, base.option_type, base.state,
        base.observed_at_ns + 1_000_000_000, base.spot,
        base.premium, base.iv_change_points, base.volume_ratio,
        "independent adjacent-strike signal",
    )
    second = store.record(second_candidate)
    assert first["accepted"] is True
    assert second["accepted"] is True
    assert len(store.latest()) == 2



def test_telegram_outbox_delivers_same_cycle_alerts_in_persisted_fifo_order():
    store = make_store()
    first = store.record(candidate())
    base = candidate()
    second_candidate = AlertCandidate(
        base.strategy, base.underlying, base.expiry, 25050.0,
        base.direction, base.option_type, base.state,
        base.observed_at_ns, base.spot, base.premium,
        base.iv_change_points, base.volume_ratio, "second strike",
    )
    second = store.record(second_candidate)
    worker = TelegramOutboxWorker(store.session_factory)
    delivered_ids = []
    for _ in range(2):
        result = worker.process_one(
            now_ns=base.observed_at_ns,
            sender=lambda payload: delivered_ids.append(payload["event_id"]),
            configured=True,
        )
        assert result["status"] == "SENT"
    assert delivered_ids == [first["event_id"], second["event_id"]]



def test_notification_worker_can_deliver_after_clock_time_without_session_cutoff():
    store = make_store()
    result = store.record(candidate())
    after_market_clock = datetime(2026, 11, 12, 15, 6, tzinfo=ZoneInfo("Asia/Kolkata"))
    assert store.expire_session_alerts(now=after_market_clock) == 0

    restarted_worker = TelegramOutboxWorker(store.session_factory)
    delivered = []
    sent = restarted_worker.process_one(
        now_ns=candidate().observed_at_ns + 1_000_000_000,
        sender=lambda payload: delivered.append(payload),
        configured=True,
    )
    assert sent["status"] == "SENT"
    assert len(delivered) == 1
    assert store.latest()[0]["state"] == "EARLY_ENTRY"
    assert store.latest()[0]["delivery_status"] == "SENT"


def test_pending_notification_survives_worker_restart_and_is_delivered():
    store = make_store()
    result = store.record(candidate())

    # The first worker/process stops before claiming the durable outbox row.
    restarted_worker = TelegramOutboxWorker(store.session_factory)
    delivered = []
    sent = restarted_worker.process_one(
        now_ns=candidate().observed_at_ns + 1_000_000_000,
        sender=lambda payload: delivered.append(payload),
        configured=True,
    )
    assert sent["status"] == "SENT"
    assert [payload["event_id"] for payload in delivered] == [result["event_id"]]
    assert store.latest()[0]["delivery_status"] == "SENT"



def test_ambiguous_telegram_transport_failure_is_not_retried():
    store = make_store()
    store.record(candidate())
    worker = TelegramOutboxWorker(store.session_factory, base_retry_seconds=1)
    calls = []

    def ambiguous_sender(_payload):
        calls.append("attempted")
        raise AmbiguousDeliveryError("remote acceptance cannot be ruled out")

    first = worker.process_one(
        now_ns=candidate().observed_at_ns,
        sender=ambiguous_sender,
        configured=True,
    )
    assert first["status"] == "UNCERTAIN"

    # Even after the ordinary retry interval, uncertain deliveries are terminal
    # for automation and must never be sent a second time.
    second = worker.process_one(
        now_ns=candidate().observed_at_ns + 120_000_000_000,
        sender=ambiguous_sender,
        configured=True,
    )
    assert second["processed"] is False
    assert calls == ["attempted"]
    assert store.latest()[0]["delivery_status"] == "UNCERTAIN"

    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "UNCERTAIN"
        assert row.lease_token is None
        assert row.lease_until_ns is None
    finally:
        session.close()



def test_mark_delivery_accepts_uncertain_for_manual_reconciliation():
    store = make_store()
    result = store.record(candidate())
    assert store.mark_delivery(result["event_id"], "uncertain") is True
    assert store.latest()[0]["delivery_status"] == "UNCERTAIN"


def test_notification_revalidates_lifecycle_after_claim_before_dispatch():
    store = make_store()
    result = store.record(candidate())
    base_factory = store.session_factory
    factory_calls = 0
    invalidated_after_claim = False

    def racing_factory():
        nonlocal factory_calls, invalidated_after_claim
        factory_calls += 1
        # Session 1 is a read-only eligibility probe, session 2 claims
        # the lease, and session 3 revalidates immediately before dispatch.
        if factory_calls == 3:
            with base_factory() as check:
                row = check.query(IVEarlyEntryNotificationOutbox).one()
                assert row.status == "IN_FLIGHT"
                assert row.lease_token is not None
            assert store.transition(
                result["event_id"], AlertState.INVALIDATED,
                reason="SPOT_WALL_BREACHED_DURING_QUEUE_HANDOFF",
            )
            invalidated_after_claim = True
        return base_factory()

    worker = TelegramOutboxWorker(racing_factory)
    delivered = []
    outcome = worker.process_one(
        now_ns=candidate().observed_at_ns,
        sender=lambda payload: delivered.append(payload),
        configured=True,
    )
    assert invalidated_after_claim
    assert outcome["status"] == "SKIPPED"
    assert delivered == []
    assert store.latest()[0]["state"] == "INVALIDATED"
    assert store.latest()[0]["delivery_status"] == "SKIPPED"


def test_notification_probe_does_not_authorize_claim_after_invalidation():
    store = make_store()
    result = store.record(candidate())
    base_factory = store.session_factory
    factory_calls = 0

    def racing_factory():
        nonlocal factory_calls
        factory_calls += 1
        if factory_calls == 2:
            # The probe saw pending work, but invalidation wins before
            # the conditional claim. The probe cannot authorize delivery.
            assert store.transition(
                result["event_id"], AlertState.INVALIDATED,
                reason="SPOT_WALL_BREACHED_BEFORE_CLAIM",
            )
        return base_factory()

    delivered = []
    outcome = TelegramOutboxWorker(racing_factory).process_one(
        now_ns=candidate().observed_at_ns,
        sender=delivered.append,
        configured=True,
    )
    assert factory_calls == 2
    assert outcome == {"processed": False, "reason": "NO_DUE_NOTIFICATION"}
    assert delivered == []
    assert store.latest()[0]["state"] == "INVALIDATED"
    assert store.latest()[0]["delivery_status"] == "SKIPPED"
    with base_factory() as check:
        row = check.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "SKIPPED"
        assert row.lease_token is None
        assert row.attempts == 0


def test_lifecycle_transition_cancels_unclaimed_outbox_but_preserves_in_flight_lease():
    store = make_store()
    queued = store.record(candidate())
    other = candidate()
    inflight_candidate = AlertCandidate(
        other.strategy, other.underlying, other.expiry, 25050.0,
        other.direction, other.option_type, other.state,
        other.observed_at_ns + 1_000_000_000, other.spot, other.premium,
        other.iv_change_points, other.volume_ratio, "in-flight test",
    )
    inflight = store.record(inflight_candidate)

    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).filter_by(
            event_id=inflight["event_id"]
        ).one()
        row.status = "IN_FLIGHT"
        row.lease_token = "active-send-lease"
        row.lease_until_ns = candidate().observed_at_ns + 60_000_000_000
        session.commit()
    finally:
        session.close()

    assert store.transition(
        queued["event_id"], AlertState.INVALIDATED, reason="PRICE_STRUCTURE_BROKE",
    )

    session = store.session_factory()
    try:
        queued_row = session.query(IVEarlyEntryNotificationOutbox).filter_by(
            event_id=queued["event_id"]
        ).one()
        inflight_row = session.query(IVEarlyEntryNotificationOutbox).filter_by(
            event_id=inflight["event_id"]
        ).one()
        assert queued_row.status == "SKIPPED"
        assert queued_row.lease_token is None
        assert queued_row.lease_until_ns is None
        # A network send already claimed by a worker cannot be cancelled
        # transactionally; leave its lease for the worker's completion path.
        assert inflight_row.status == "IN_FLIGHT"
        assert inflight_row.lease_token == "active-send-lease"
    finally:
        session.close()

    latest = {row["id"]: row for row in store.latest(limit=10)}
    assert latest[queued["event_id"]]["delivery_status"] == "SKIPPED"



def test_telegram_rate_limit_retry_after_is_honored_and_not_sent_early():
    store = make_store()
    store.record(candidate())
    worker = TelegramOutboxWorker(store.session_factory, base_retry_seconds=5)
    now_ns = candidate().observed_at_ns

    limited = worker.process_one(
        now_ns=now_ns,
        sender=lambda _payload: (_ for _ in ()).throw(TelegramRateLimitError(30)),
        configured=True,
    )
    assert limited["status"] == "RETRY"

    session = store.session_factory()
    try:
        row = session.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status == "RETRY"
        assert row.next_attempt_ns == now_ns + 30_000_000_000
        assert row.lease_token is None
        assert row.lease_until_ns is None
    finally:
        session.close()

    too_early = worker.process_one(
        now_ns=now_ns + 29_000_000_000,
        sender=lambda _payload: (_ for _ in ()).throw(AssertionError("sent before Retry-After")),
        configured=True,
    )
    assert too_early["processed"] is False
    assert too_early["reason"] == "NO_DUE_NOTIFICATION"

    sent = []
    retried = worker.process_one(
        now_ns=now_ns + 30_000_000_000,
        sender=lambda payload: sent.append(payload["event_id"]),
        configured=True,
    )
    assert retried["status"] == "SENT"
    assert len(sent) == 1


def test_telegram_outbox_payload_carries_source_change_timestamps():
    store = make_store()
    base = candidate()
    metadata = {
        "checks": {
            "change_timestamps_ns": {"ce_quote": base.observed_at_ns - 2_000_000_000},
            "history_timestamps_ns": {"ce": [{"quote": base.observed_at_ns - 60_000_000_000}]},
        }
    }
    with_metadata = AlertCandidate(
        base.strategy, base.underlying, base.expiry, base.strike,
        base.direction, base.option_type, base.state, base.observed_at_ns,
        base.spot, base.premium, base.iv_change_points, base.volume_ratio,
        base.reason, metadata,
    )
    recorded = store.record(with_metadata)
    assert recorded["accepted"]
    import json
    with store.session_factory() as session:
        row = session.get(IVEarlyEntryAlertEvent, recorded["event_id"])
        assert json.loads(row.metadata_json)["_setup_fingerprint"] == recorded["setup_fingerprint"]
        outbox = session.query(IVEarlyEntryNotificationOutbox).one()
        assert json.loads(outbox.payload_json)["metadata"] == metadata
    assert with_metadata.metadata == metadata
    delivered = []
    worker = TelegramOutboxWorker(store.session_factory)
    result = worker.process_one(
        now_ns=base.observed_at_ns, sender=lambda payload: delivered.append(payload),
        configured=True,
    )
    assert result["status"] == "SENT"
    assert delivered[0]["metadata"] == metadata
    assert store.latest()[0]["metadata"] == metadata

def test_two_workers_atomically_claim_one_outbox_row(tmp_path):
    database = tmp_path / "concurrent-outbox.sqlite"
    engine_a = create_engine(
        f"sqlite:///{database}",
        connect_args={"check_same_thread": False, "timeout": 10},
    )
    Base.metadata.create_all(engine_a, tables=[
        IVEarlyEntryAlertEvent.__table__, IVEarlyEntryCooldown.__table__,
        IVEarlyEntryNotificationOutbox.__table__,
    ])
    engine_b = create_engine(
        f"sqlite:///{database}",
        connect_args={"check_same_thread": False, "timeout": 10},
    )
    factory_a = sessionmaker(bind=engine_a, expire_on_commit=False)
    factory_b = sessionmaker(bind=engine_b, expire_on_commit=False)
    store = AlertCooldownStore(factory_a)
    store.record(candidate())

    start_together = Barrier(2)
    sender_entered = Event()
    release_sender = Event()
    delivered = []
    delivered_lock = Lock()

    def sender(payload):
        with delivered_lock:
            delivered.append(payload["event_id"])
        sender_entered.set()
        # Hold the winning worker in its network phase while the other worker
        # attempts to claim. The lease must make the second claim a no-op.
        release_sender.wait(timeout=2)

    def run(factory):
        worker = TelegramOutboxWorker(factory)
        start_together.wait(timeout=2)
        return worker.process_one(
            now_ns=candidate().observed_at_ns,
            sender=sender,
            configured=True,
        )

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(run, factory_a)
            second = pool.submit(run, factory_b)
            assert sender_entered.wait(timeout=2)
            outcomes = [first.result(timeout=5), second.result(timeout=5)]
            release_sender.set()

        assert sum(result.get("status") == "SENT" for result in outcomes) == 1
        assert sum(result.get("reason") == "NO_DUE_NOTIFICATION" for result in outcomes) == 1
        assert len(delivered) == 1

        session = factory_a()
        try:
            row = session.query(IVEarlyEntryNotificationOutbox).one()
            assert row.status == "SENT"
            assert row.attempts == 1
            assert row.lease_token is None
            assert row.lease_until_ns is None
        finally:
            session.close()
    finally:
        release_sender.set()
        engine_a.dispose()
        engine_b.dispose()



def test_banknifty_identity_survives_telegram_outbox_and_restart_snapshot_recovery():
    from app.scanner.iv_skew_flip.alerts.orchestrator import IVEarlyEntryAlertEngine

    store = make_store()
    nifty = candidate()
    bank = AlertCandidate(
        "IV_VOLUME_MOMENTUM", "BANKNIFTY", "2026-11-26", 58000.0,
        "BULLISH", "CE", AlertState.EARLY_ENTRY,
        nifty.observed_at_ns, 58100.0, 125.0, 0.25, 3.0,
        "BANKNIFTY monthly pilot alert",
        {"calibration_status": "PILOT", "strike_step": 100},
    )
    store.record(nifty)
    store.record(bank)

    delivered = []
    worker = TelegramOutboxWorker(store.session_factory)
    for _ in range(2):
        outcome = worker.process_one(
            now_ns=nifty.observed_at_ns,
            sender=lambda payload: delivered.append(payload),
            configured=True,
        )
        assert outcome["status"] == "SENT"

    by_underlying = {payload["underlying"]: payload for payload in delivered}
    assert by_underlying["BANKNIFTY"]["expiry"] == "2026-11-26"
    assert by_underlying["BANKNIFTY"]["strike"] == 58000.0
    assert by_underlying["BANKNIFTY"]["metadata"]["calibration_status"] == "PILOT"
    assert by_underlying["NIFTY"]["expiry"] == "2026-11-19"

    # A newly constructed engine has no in-memory state. Its first per-index
    # snapshot must restore the durable rows for the WebSocket snapshot path.
    restarted_engine = IVEarlyEntryAlertEngine(store)
    recovered = restarted_engine.snapshot_all()
    assert recovered["NIFTY"]["history_recovery"] == "RESTORED"
    assert recovered["BANKNIFTY"]["history_recovery"] == "RESTORED"
    assert [row["underlying"] for row in recovered["NIFTY"]["alerts"]] == ["NIFTY"]
    assert [row["underlying"] for row in recovered["BANKNIFTY"]["alerts"]] == ["BANKNIFTY"]
    assert recovered["BANKNIFTY"]["alerts"][0]["expiry"] == "2026-11-26"

def test_alert_history_filter_keeps_nifty_and_banknifty_pages_independent():
    store = make_store()
    base = candidate()
    nifty = store.record(base)
    bank_base = AlertCandidate(
        base.strategy, "BANKNIFTY", "2026-11-26", 58000.0,
        base.direction, base.option_type, base.state,
        base.observed_at_ns, 58100.0, base.premium,
        base.iv_change_points, base.volume_ratio, "bank monthly",
        {"calibration_status": "PILOT"},
    )
    bank = store.record(bank_base)

    assert [row["id"] for row in store.latest(underlying="NIFTY")] == [nifty["event_id"]]
    assert [row["id"] for row in store.latest(underlying="BANKNIFTY")] == [bank["event_id"]]
    assert {row["underlying"] for row in store.latest()} == {"NIFTY", "BANKNIFTY"}

    # Equal timestamps must still paginate independently by (timestamp, id).
    page = store.latest(limit=1, underlying="BANKNIFTY")
    assert page[0]["id"] == bank["event_id"]
    assert store.latest(
        limit=1, underlying="BANKNIFTY",
        before_observed_at_ns=page[0]["observed_at_ns"],
        before_id=page[0]["id"],
    ) == []



def test_same_structural_setup_is_suppressed_even_on_later_observation():
    store = make_store()
    base = candidate()
    metadata = {"checks": {"history_timestamps_ns": {"spot_bars": [100 + i for i in range(15)]}}}
    first_candidate = AlertCandidate(
        base.strategy, base.underlying, base.expiry, base.strike,
        base.direction, base.option_type, base.state, base.observed_at_ns,
        base.spot, base.premium, base.iv_change_points, base.volume_ratio,
        base.reason, metadata,
    )
    first = store.record(first_candidate)
    later = AlertCandidate(
        base.strategy, base.underlying, base.expiry, base.strike,
        base.direction, base.option_type, base.state, base.observed_at_ns + 30_000_000_000,
        base.spot + 1.0, base.premium, base.iv_change_points, base.volume_ratio,
        base.reason, metadata,
    )
    second = store.record(later)
    assert first["accepted"] is True
    assert second["accepted"] is False
    assert second["reason"] == "DUPLICATE_SETUP"
    assert len(store.latest()) == 1


def test_new_structural_setup_replaces_cooldown_immediately():
    store = make_store()
    base = candidate()
    def with_bars(bars, ts):
        return AlertCandidate(
            base.strategy, base.underlying, base.expiry, base.strike,
            base.direction, base.option_type, base.state, ts,
            base.spot, base.premium, base.iv_change_points, base.volume_ratio,
            base.reason, {"checks": {"history_timestamps_ns": {"spot_bars": bars}}},
        )
    first = store.record(with_bars([100 + i for i in range(15)], base.observed_at_ns))
    second = store.record(with_bars([200 + i for i in range(15)], base.observed_at_ns + 1_000_000_000))
    assert first["accepted"] is True
    assert second["accepted"] is True
    assert len(store.latest()) == 2
    session = store.session_factory()
    try:
        cooldown = session.get(IVEarlyEntryCooldown, first["cooldown_key"])
        assert cooldown.last_alert_ns == base.observed_at_ns + 1_000_000_000
    finally:
        session.close()


def test_oi_wall_setup_fingerprint_changes_with_rejection_candle():
    base = candidate()
    first = AlertCandidate(
        "OI_WALL_REJECTION", base.underlying, base.expiry, base.strike,
        base.direction, base.option_type, base.state, base.observed_at_ns,
        base.spot, base.premium, base.iv_change_points, base.volume_ratio,
        base.reason, {"wall_strike": base.strike, "checks": {
            "change_timestamps_ns": {"rejection_candle": 1},
            "wall_history_timestamps_ns": [{"oi": 1}, {"oi": 2}, {"oi": 3}],
        }},
    )
    second = AlertCandidate(
        first.strategy, first.underlying, first.expiry, first.strike,
        first.direction, first.option_type, first.state, first.observed_at_ns + 1,
        first.spot, first.premium, first.iv_change_points, first.volume_ratio,
        first.reason, {"wall_strike": base.strike, "checks": {
            "change_timestamps_ns": {"rejection_candle": 2},
            "wall_history_timestamps_ns": [{"oi": 1}, {"oi": 2}, {"oi": 3}],
        }},
    )
    assert AlertCooldownStore.setup_fingerprint(first) != AlertCooldownStore.setup_fingerprint(second)


def test_production_dispatch_rejects_previous_session_before_lifecycle_sweep():
    from dataclasses import replace
    store = make_store()
    prior = datetime(2026,11,11,14,tzinfo=ZoneInfo("Asia/Kolkata"))
    today = datetime(2026,11,12,9,20,tzinfo=ZoneInfo("Asia/Kolkata"))
    store.record(replace(candidate(), observed_at_ns=int(prior.timestamp())*10**9))
    worker = TelegramOutboxWorker(store.session_factory, enforce_session_identity=True)
    sent=[]
    result=worker.process_one(now_ns=int(today.timestamp())*10**9,sender=sent.append,configured=True)
    assert result["status"]=="SKIPPED" and result["error"]=="PRIOR_SESSION_ALERT"
    assert not sent and store.latest()[0]["state"]=="EXPIRED"


def test_production_same_session_old_observation_remains_deliverable_without_age_gate():
    from dataclasses import replace
    store=make_store()
    observed=datetime(2026,11,12,9,15,tzinfo=ZoneInfo("Asia/Kolkata"))
    now=datetime(2026,11,12,14,55,tzinfo=ZoneInfo("Asia/Kolkata"))
    stamp=int(observed.timestamp())*10**9
    store.record(replace(candidate(),observed_at_ns=stamp,metadata={"checks":{"change_timestamps_ns":{"ce_quote":stamp}}}))
    sent=[]
    worker=TelegramOutboxWorker(store.session_factory,enforce_session_identity=True)
    assert worker.process_one(now_ns=int(now.timestamp())*10**9,sender=sent.append,configured=True)["status"]=="SENT"
    assert len(sent)==1


def test_waiting_config_does_not_exhaust_real_attempt_budget_and_payload_corruption_is_terminal():
    store=make_store()
    base=candidate().observed_at_ns
    store.record(candidate())
    worker=TelegramOutboxWorker(store.session_factory,max_attempts=1)
    for i in range(4):
        assert worker.process_one(now_ns=base+i*60*10**9,sender=None,configured=False)["status"]=="WAITING_CONFIG"
    with store.session_factory() as db:
        row=db.query(IVEarlyEntryNotificationOutbox).one()
        assert row.attempts==0
        row.payload_json='{"event_id":999,"underlying":"BANKNIFTY"}'
        db.commit()
    sent=[]
    result=worker.process_one(now_ns=base+4*60*10**9,sender=sent.append,configured=True)
    assert result["status"]=="FAILED" and result["error"]=="INVALID_NOTIFICATION_PAYLOAD"
    assert not sent
    assert store.latest()[0]["delivery_status"]=="FAILED"


def test_final_delivery_cas_fences_owner_change_between_original_read_and_update():
    from sqlalchemy import event as sql_event

    store=make_store()
    store.record(candidate())
    worker=TelegramOutboxWorker(store.session_factory)
    engine=store.session_factory.kw["bind"]
    intercepted=[]
    def swap_before_update(conn,cursor,statement,parameters,context,executemany):
        # Simulate an owner change after finalization reads IN_FLIGHT, but
        # immediately before its actual DB UPDATE. The SQL CAS must lose.
        if statement.startswith("UPDATE iv_early_entry_notification_outbox SET") and "RETURNING" in statement and not intercepted:
            intercepted.append(True)
            cursor.execute("UPDATE iv_early_entry_notification_outbox SET lease_token='new-owner' WHERE status='IN_FLIGHT'")
    def sender(_):
        sql_event.listen(engine,"before_cursor_execute",swap_before_update)
    try:
        result=worker.process_one(now_ns=candidate().observed_at_ns,sender=sender,configured=True)
    finally:
        sql_event.remove(engine,"before_cursor_execute",swap_before_update)
    assert intercepted and result["status"]=="LEASE_LOST"
    with store.session_factory() as db:
        row=db.query(IVEarlyEntryNotificationOutbox).one()
        assert row.status=="IN_FLIGHT" and row.lease_token=="new-owner"
        assert db.get(IVEarlyEntryAlertEvent,row.event_id).delivery_status=="PENDING"


def test_same_spot_one_bar_roll_does_not_manufacture_duplicate_momentum_alert():
    from dataclasses import replace
    store = make_store()
    base = candidate()
    def setup(first, offset, spot):
        return replace(base, observed_at_ns=base.observed_at_ns + offset, spot=spot,
            metadata={"checks": {"history_timestamps_ns": {"spot_bars": list(range(first, first+15))}}})
    assert store.record(setup(100, 0, base.spot))["accepted"] is True
    duplicate = store.record(setup(101, 3_000_000_000, base.spot))
    assert duplicate["accepted"] is False
    assert duplicate["reason"] == "DUPLICATE_SETUP"
    assert store.record(setup(101, 4_000_000_000, base.spot + 1))["accepted"] is True


def test_directional_episode_dedup_across_strikes_and_restart():
    from dataclasses import replace
    store = make_store()
    base = candidate()
    metadata = {"_directional_episode_claim": True, "checks": {
        "history_timestamps_ns": {"spot_bars": list(range(100,115))}}}
    first = replace(base, metadata=metadata)
    assert store.record(first)["accepted"] is True
    restarted = AlertCooldownStore(store.session_factory)
    second = replace(first, strike=25050.0, observed_at_ns=base.observed_at_ns+1)
    result = restarted.record(second)
    assert result["accepted"] is False
    assert result["reason"] == "DUPLICATE_DIRECTIONAL_EPISODE"
    assert len(store.latest()) == 1
    with store.session_factory() as session:
        assert session.query(IVEarlyEntryNotificationOutbox).count() == 1
        assert session.get(IVEarlyEntryCooldown, store.key(second)) is None


def test_directional_episode_preserves_independent_windows_but_requires_reversal_evidence():
    from dataclasses import replace
    store = make_store()
    stamp = int(datetime(2026, 12, 11, 11, 50, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()) * 10**9
    base = replace(candidate(stamp), expiry="2026-12-15")
    def marked(first, **kwargs):
        return replace(base, metadata={"_directional_episode_claim": True, "checks": {
            "history_timestamps_ns": {"spot_bars": list(range(first,first+15))}}}, **kwargs)
    first = store.record(marked(100))
    assert first["accepted"] is True
    opposite = marked(100, strike=25050.0, direction="BEARISH", option_type="PE",
                      observed_at_ns=stamp+10**9)
    rejected = store.record(opposite)
    assert rejected["accepted"] is False
    assert rejected["reason"] == "REVERSAL_EVIDENCE_UNAVAILABLE"
    # Rejecting a direction must not leave a contract or episode claim,
    # invalidate the original signal, or enqueue a Telegram alert.
    with store.session_factory() as session:
        assert session.get(IVEarlyEntryCooldown, store.key(opposite)) is None
        assert session.get(IVEarlyEntryCooldown, store._directional_episode_key(opposite)) is None
        assert session.get(IVEarlyEntryAlertEvent, first["event_id"]).state == "EARLY_ENTRY"
        assert session.query(IVEarlyEntryNotificationOutbox).count() == 1
    assert store.record(marked(100, strike=64600, underlying="BANKNIFTY",
                               expiry="2026-12-29", spot=64600.0,
                               direction="BEARISH", option_type="PE"))["accepted"] is True
    assert store.record(marked(200, strike=25050.0,
                               observed_at_ns=stamp+2*10**9))["accepted"] is True
    assert len(store.latest()) == 3


def _structural_episode(base, first, low=24990, high=25010, **changes):
    from dataclasses import replace
    return replace(base, metadata={"_directional_episode_claim": True, "checks": {
        "history_timestamps_ns": {"spot_bars": list(range(first,first+15))},
        "consolidation_geometry": {"low": low, "high": high}}}, **changes)


def test_overlapping_directional_window_with_unchanged_corridor_is_suppressed():
    store = make_store()
    base = candidate()
    first = _structural_episode(base,100)
    assert store.record(first)["accepted"]
    # Another strike, new completed candle and changed spot, but same corridor.
    second = _structural_episode(base,101,strike=25050.0,spot=25002.0,
                                 observed_at_ns=base.observed_at_ns+1)
    result = AlertCooldownStore(store.session_factory).record(second)
    assert not result["accepted"]
    assert result["reason"] == "OVERLAPPING_DIRECTIONAL_EPISODE"
    with store.session_factory() as session:
        assert session.query(IVEarlyEntryNotificationOutbox).count() == 1
        assert session.get(IVEarlyEntryCooldown, store.key(second)) is None


def test_structural_episode_rearms_on_changed_corridor_or_disjoint_window():
    store = make_store()
    base = candidate()
    assert store.record(_structural_episode(base,100))["accepted"]
    assert store.record(_structural_episode(base,101,low=24985,strike=25050.0,
        observed_at_ns=base.observed_at_ns+1))["accepted"]
    assert store.record(_structural_episode(base,200,low=24985,strike=25100.0,
        observed_at_ns=base.observed_at_ns+2))["accepted"]


def test_invalidated_structural_episode_allows_new_window():
    store = make_store()
    base = candidate()
    first = store.record(_structural_episode(base,100))
    assert store.transition(first["event_id"], AlertState.INVALIDATED, reason="structure broke")
    assert store.record(_structural_episode(base,101,strike=25050.0,
        observed_at_ns=base.observed_at_ns+1))["accepted"]


def test_momentum_direction_gate_persists_across_restart_and_allows_boundary_break():
    from dataclasses import replace
    start=int(datetime(2026,12,11,11,50,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    def signal(stamp,direction,spot,*,source=None):
        return replace(candidate(stamp),expiry="2026-12-15",
            direction=direction,option_type="CE" if direction=="BULLISH" else "PE",
            spot=spot,metadata={"_directional_episode_claim":True,
                "checks":{"history_timestamps_ns":{"spot_bars":[stamp-(15-i)*60*10**9 for i in range(15)]},
                          "consolidation_geometry":{"low":24990,"high":25010}},
                "market_structure":{"quality":"OBSERVED","session_date":"2026-12-11",
                    "spot":spot,"spot_timestamp_ns":stamp if source is None else source}})
    store=make_store()
    first=store.record(signal(start,"BULLISH",25000))
    assert first["accepted"]
    restarted=AlertCooldownStore(store.session_factory)
    assert restarted.record(signal(start+362*10**9,"BEARISH",25005))["reason"]=="OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE"
    assert restarted.record(signal(start+363*10**9,"BEARISH",24989,source=start))["reason"]=="REVERSAL_EVIDENCE_UNAVAILABLE"
    assert len(restarted.latest())==1
    flip=restarted.record(signal(start+364*10**9,"BEARISH",24989))
    assert flip["accepted"]
    history=restarted.latest()
    assert history[0]["direction"]=="BEARISH"
    assert history[1]["state"]=="INVALIDATED" and history[1]["delivery_status"]=="SKIPPED"
    assert restarted.record(signal(start+365*10**9,"BULLISH",25005))["reason"]=="OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE"
    assert restarted.record(signal(start+366*10**9,"BULLISH",25011))["accepted"]


def test_direction_gate_does_not_share_state_across_indices():
    from dataclasses import replace
    stamp=int(datetime(2026,12,11,11,50,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    first=replace(candidate(stamp),expiry="2026-12-15",
        metadata={"_directional_episode_claim":True})
    store=make_store()
    assert store.record(first)["accepted"]
    assert store.record(replace(first,underlying="BANKNIFTY",direction="BEARISH",option_type="PE"))["accepted"]


def test_cross_strategy_direction_protection_uses_original_setup_boundary():
    from dataclasses import replace
    start=int(datetime(2026,12,11,11,50,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    def make(stamp, strategy, direction, spot):
        return replace(candidate(stamp),expiry="2026-12-15",strategy=strategy,
            direction=direction,option_type="CE" if direction=="BULLISH" else "PE",
            spot=spot,metadata={"_directional_publication_guard":True,
                "wall_strike":25010,
                "checks":{"history_timestamps_ns":{"spot_bars":[stamp-(15-i)*60*10**9 for i in range(15)]},
                          "consolidation_geometry":{"low":24990,"high":25010}},
                "market_structure":{"quality":"OBSERVED","session_date":"2026-12-11",
                    "spot":spot,"spot_timestamp_ns":stamp}})
    store=make_store()
    assert store.record(make(start,"IV_VOLUME_MOMENTUM","BULLISH",25000))["accepted"]
    assert store.record(make(start+10**9,"OI_WALL_REJECTION","BEARISH",25000))["reason"]=="OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE"
    assert store.record(make(start+2*10**9,"OI_WALL_REJECTION","BEARISH",24989))["accepted"]
    assert store.record(make(start+3*10**9,"IV_VOLUME_MOMENTUM","BULLISH",25009))["reason"]=="OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE"
    assert store.record(make(start+4*10**9,"IV_VOLUME_MOMENTUM","BULLISH",25011))["accepted"]
    assert [r["state"] for r in store.latest()] == ["EARLY_ENTRY","INVALIDATED","INVALIDATED"]


def test_concurrent_opposite_direction_first_publications_are_serialized(tmp_path):
    from dataclasses import replace
    stamp=int(datetime(2026,12,11,11,50,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    engine=create_engine("sqlite:///"+str(tmp_path/"directions.db"),
                         connect_args={"timeout":10})
    Base.metadata.create_all(engine,tables=[IVEarlyEntryAlertEvent.__table__,
        IVEarlyEntryCooldown.__table__,IVEarlyEntryNotificationOutbox.__table__])
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    gate=Barrier(2)
    metadata={"_directional_publication_guard":True,
        "checks":{"history_timestamps_ns":{"spot_bars":[stamp-(15-i)*60*10**9 for i in range(15)]},
                  "consolidation_geometry":{"low":24990,"high":25010}},
        "market_structure":{"quality":"OBSERVED","session_date":"2026-12-11",
            "spot":25000,"spot_timestamp_ns":stamp}}
    def publish(direction):
        event=replace(candidate(stamp),expiry="2026-12-15",direction=direction,
                      option_type="CE" if direction=="BULLISH" else "PE",metadata=metadata)
        gate.wait(timeout=5)
        return AlertCooldownStore(factory).record(event)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(publish,("BULLISH","BEARISH")))
        assert sum(bool(r["accepted"]) for r in results)==1
        assert len(AlertCooldownStore(factory).latest())==1
        with factory() as session:
            assert session.query(IVEarlyEntryNotificationOutbox).count()==1
    finally:
        engine.dispose()


def test_older_active_setup_is_not_hidden_by_latest_invalidated_event():
    from dataclasses import replace
    stamp=int(datetime(2026,12,11,11,50,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    def setup(offset,direction,spot,low=24990,strike=25000):
        now=stamp+offset*10**9
        return replace(candidate(now,strike),expiry="2026-12-15",direction=direction,
            option_type="CE" if direction=="BULLISH" else "PE",spot=spot,
            metadata={"_directional_publication_guard":True,
                "checks":{"history_timestamps_ns":{"spot_bars":[now-(15-i)*60*10**9 for i in range(15)]},
                          "consolidation_geometry":{"low":low,"high":25010}},
                "market_structure":{"quality":"OBSERVED","session_date":"2026-12-11",
                                    "spot":spot,"spot_timestamp_ns":now}})
    store=make_store()
    first=store.record(setup(0,"BULLISH",25000,low=24980))
    second=store.record(setup(1,"BULLISH",25000,strike=25050))
    assert first["accepted"] and second["accepted"]
    assert store.transition(second["event_id"],AlertState.INVALIDATED,reason="independent invalidation")
    blocked=store.record(setup(2,"BEARISH",24985))
    assert blocked["reason"]=="OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE"
    assert store.record(setup(3,"BEARISH",24979))["accepted"]


def test_all_opposite_boundaries_validate_before_atomic_invalidation():
    from dataclasses import replace
    import json
    stamp=int(datetime(2026,12,11,11,50,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    def setup(offset,direction,spot,low,strike):
        now=stamp+offset*10**9
        return replace(candidate(now,strike),expiry="2026-12-15",direction=direction,
            option_type="CE" if direction=="BULLISH" else "PE",spot=spot,
            metadata={"_directional_publication_guard":True,
                "checks":{"history_timestamps_ns":{"spot_bars":[now-(15-i)*60*10**9 for i in range(15)]},
                          "consolidation_geometry":{"low":low,"high":25010}},
                "market_structure":{"quality":"OBSERVED","session_date":"2026-12-11",
                                    "spot":spot,"spot_timestamp_ns":now}})
    store=make_store()
    first=store.record(setup(0,"BULLISH",25000,24990,25000))
    second=store.record(setup(1,"BULLISH",25000,24980,25050))
    assert first["accepted"] and second["accepted"]
    assert store.record(setup(2,"BEARISH",24985,24970,25100))["reason"]=="OPPOSITE_PRESSURE_PRIOR_SETUP_ACTIVE"
    assert all(row["state"]=="EARLY_ENTRY" for row in store.latest())
    flip=store.record(setup(3,"BEARISH",24979,24970,25100))
    assert flip["accepted"]
    assert [row["state"] for row in store.latest()]==["EARLY_ENTRY","INVALIDATED","INVALIDATED"]
    with store.session_factory() as session:
        payload=json.loads(session.query(IVEarlyEntryNotificationOutbox).filter_by(event_id=flip["event_id"]).one().payload_json)
        evidence=payload["metadata"]["directional_reversal_evidence"]
        assert {r["event_id"] for r in evidence["invalidated_setups"]}=={first["event_id"],second["event_id"]}
        assert evidence["spot"]==24979
        assert session.query(IVEarlyEntryNotificationOutbox).filter_by(status="SKIPPED").count()==2


def test_reversal_uses_exchange_source_order_not_previous_evaluation_clock():
    from dataclasses import replace
    stamp=int(datetime(2026,12,11,11,50,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
    def setup(offset,direction,spot,source):
        now=stamp+offset*10**9
        return replace(candidate(now),expiry="2026-12-15",direction=direction,
            option_type="CE" if direction=="BULLISH" else "PE",spot=spot,
            metadata={"_directional_publication_guard":True,
                "checks":{"history_timestamps_ns":{"spot_bars":[stamp-(16-i)*60*10**9 for i in range(15)]},
                          "consolidation_geometry":{"low":24990,"high":25010}},
                "market_structure":{"quality":"OBSERVED","session_date":"2026-12-11",
                                    "spot":spot,"spot_timestamp_ns":source}})
    store=make_store()
    assert store.record(setup(0,"BULLISH",25000,stamp-5*10**9))["accepted"]
    assert store.record(setup(1,"BEARISH",24989,stamp-5*10**9))["reason"]=="REVERSAL_EVIDENCE_UNAVAILABLE"
    assert store.record(setup(2,"BEARISH",24989,stamp-6*10**9))["reason"]=="REVERSAL_EVIDENCE_UNAVAILABLE"
    # New source tick is still older than prior local alert processing time.
    assert store.record(setup(3,"BEARISH",24989,stamp-2*10**9))["accepted"]


def test_idle_outbox_poll_does_not_require_sqlite_writer_lock(tmp_path):
    from sqlalchemy import event

    engine = create_engine("sqlite:///" + str(tmp_path / "outbox.sqlite"),
                           connect_args={"timeout": 0.05})
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("PRAGMA journal_mode=WAL")
        Base.metadata.create_all(engine, tables=[
            IVEarlyEntryAlertEvent.__table__, IVEarlyEntryCooldown.__table__,
            IVEarlyEntryNotificationOutbox.__table__,
        ])
        session_factory = sessionmaker(bind=engine, expire_on_commit=False)
        worker = TelegramOutboxWorker(session_factory)
        statements = []

        def record_sql(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement.lstrip().split()[0].upper())

        with engine.connect() as blocker:
            blocker.exec_driver_sql("BEGIN IMMEDIATE")
            event.listen(engine, "before_cursor_execute", record_sql)
            try:
                result = worker.process_one(now_ns=candidate().observed_at_ns,
                    sender=lambda payload: (_ for _ in ()).throw(AssertionError("unexpected send")),
                    configured=True)
                assert result == {"processed": False, "reason": "NO_DUE_NOTIFICATION"}
                assert statements == ["SELECT"]
            finally:
                event.remove(engine, "before_cursor_execute", record_sql)
                blocker.rollback()
        store = AlertCooldownStore(session_factory)
        assert store.record(candidate())["accepted"]
        sent = []
        result = worker.process_one(now_ns=candidate().observed_at_ns,
                                    sender=sent.append, configured=True)
        assert result["status"] == "SENT"
        assert len(sent) == 1
        assert not worker.process_one(now_ns=candidate().observed_at_ns,
                                      sender=sent.append, configured=True)["processed"]
        assert len(sent) == 1
    finally:
        engine.dispose()


def test_alert_store_lifecycle_mutations_start_with_begin_immediate(tmp_path):
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    from app.core.database import Base
    from app.scanner.iv_skew_flip.alerts.models import AlertState
    from app.scanner.iv_skew_flip.alerts.store import AlertCooldownStore

    engine = create_engine(
        f"sqlite:///{tmp_path / 'store-immediate.sqlite'}",
        connect_args={"check_same_thread": False},
    )
    try:
        Base.metadata.create_all(engine, tables=[
            IVEarlyEntryAlertEvent.__table__, IVEarlyEntryCooldown.__table__,
            IVEarlyEntryNotificationOutbox.__table__,
        ])
        session_factory = sessionmaker(bind=engine, expire_on_commit=False)
        store = AlertCooldownStore(session_factory)
        recorded = store.record(candidate())
        assert recorded["accepted"]
        statements = []

        def record_sql(_conn, _cursor, statement, _parameters, _context, _executemany):
            statements.append(statement.strip().upper())

        event.listen(engine, "before_cursor_execute", record_sql)
        try:
            assert store.transition(recorded["event_id"], AlertState.INVALIDATED, reason="TEST")
            assert statements[0] == "BEGIN IMMEDIATE"
            statements.clear()
            assert store.invalidate_breached_oi_walls(spot=25000.0, observed_at_ns=candidate().observed_at_ns) == 0
            assert statements[0] == "BEGIN IMMEDIATE"
        finally:
            event.remove(engine, "before_cursor_execute", record_sql)
    finally:
        engine.dispose()
