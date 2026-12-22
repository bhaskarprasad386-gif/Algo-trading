from threading import Event
from types import SimpleNamespace
from time import monotonic, sleep, time_ns

from app.market_data.contracts import InstrumentKey
from app.market_data.shared_index_instrument_recovery import SharedIndexInstrumentRecoverySupervisor


def _wait(predicate, timeout=2.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(0.005)
    return bool(predicate())


def _supervisor(snapshot_provider, resubscribe, *, descriptor=None):
    key = InstrumentKey("NFO", "NFO", "12345")
    supervisor = SharedIndexInstrumentRecoverySupervisor(
        descriptor_for_key=lambda _key: descriptor or object(),
        snapshot_provider=snapshot_provider,
        resubscribe=resubscribe,
        min_snapshot_interval_seconds=0,
    )
    return key, supervisor


def test_gap_recovery_keeps_rest_snapshot_out_of_market_tick_stream_and_waits_for_live():
    snapshot_calls, resubscribe_calls = [], []
    key, supervisor = _supervisor(
        lambda descriptor: snapshot_calls.append(descriptor) or {
            "status": "SNAPSHOT_RECEIVED",
            "source": "ANGEL_ONE_FULL_QUOTE_REST",
            "ltp": 22000.0,
            "not_injected_as_tick": True,
        },
        lambda instrument: resubscribe_calls.append(instrument) or {
            "subscription_request_sent": True,
            "broker_acknowledgement_observed": False,
            "socket_owner_unchanged": True,
        },
    )
    supervisor.start()
    try:
        assert supervisor.request(
            key, session_id="session-a", previous_sequence=100, current_sequence=104
        )
        assert _wait(lambda: supervisor.snapshot()["by_instrument"][key.value]["status"]
                     == "RESUBSCRIBE_SENT_WAITING_FOR_LIVE_OBSERVATION")
        state = supervisor.snapshot()["by_instrument"][key.value]
        assert len(snapshot_calls) == 1
        assert resubscribe_calls == [key]
        assert state["snapshot_status"] == "SNAPSHOT_RECEIVED_DIAGNOSTIC_ONLY"
        assert state["snapshot"]["not_injected_as_tick"] is True
        assert state["gap_recovered"] is False
        assert state["replay_status"] == "NOT_SUPPORTED_NO_HISTORICAL_TICK_REPLAY"

        # The gap-triggering event may be processed after the control-plane
        # recovery worker has already sent the resubscribe request. It must not
        # be mistaken for a post-resubscribe live observation.
        supervisor.observe_live(
            key, session_id="session-a", sequence_status="GAP",
            record=SimpleNamespace(ltp=22000.0, exchange_timestamp_ns=123456000),
            event_id="session-a:NFO:NFO:12345:104",
            durable_admission_acknowledged=True,
        )
        assert supervisor.snapshot()["by_instrument"][key.value]["status"] == (
            "RESUBSCRIBE_SENT_WAITING_FOR_LIVE_OBSERVATION"
        )

        supervisor.observe_live(
            key, session_id="session-a",
            sequence_status="CONTIGUOUS_AFTER_GAP_UNRECOVERED",
            record=SimpleNamespace(ltp=22001.0, exchange_timestamp_ns=123456789, received_at_wall_ns=time_ns()),
            event_id="session-a:NFO:NFO:12345:101",
            durable_admission_acknowledged=True,
        )
        state = supervisor.snapshot()["by_instrument"][key.value]
        assert state["status"] == "LIVE_OBSERVATION_RESUMED_GAP_UNRECOVERED"
        assert state["gap_recovered"] is False
        assert state["snapshot_to_live_ltp_delta"] == 1.0
        assert state["snapshot_live_reconciliation"] == "CURRENT_STATE_VALUES_COMPARED"
        assert state["first_live_exchange_timestamp_ns"] == 123456789
        assert state["historical_gap_status"] == "UNRECOVERED_NO_TICK_REPLAY"
        assert state["durable_replay_live_reconciliation"] == {
            "event_id": "session-a:NFO:NFO:12345:101",
            "live_state_accepted": True,
            "durable_admission_acknowledged": True,
            "local_replay_source": "DURABLE_SHARED_INDEX_JOURNAL",
            "broker_historical_tick_replay": "UNSUPPORTED_OR_NOT_EXPOSED",
        }
    finally:
        assert supervisor.stop(timeout=2.0, drain=True)


def test_snapshot_failure_does_not_prevent_targeted_resubscribe():
    calls = []
    key, supervisor = _supervisor(
        lambda _descriptor: (_ for _ in ()).throw(RuntimeError("REST snapshot unavailable")),
        lambda instrument: calls.append(instrument) or {"subscription_request_sent": True},
    )
    supervisor.start()
    try:
        assert supervisor.request(key, session_id="s", previous_sequence=1, current_sequence=3)
        assert _wait(lambda: supervisor.snapshot()["by_instrument"][key.value]["status"]
                     == "RESUBSCRIBE_SENT_WAITING_FOR_LIVE_OBSERVATION")
        state = supervisor.snapshot()["by_instrument"][key.value]
        assert calls == [key]
        assert state["snapshot_status"] == "SNAPSHOT_UNAVAILABLE"
        assert "REST snapshot unavailable" in state["snapshot_error"]
        assert state["resubscribe"]["subscription_request_sent"] is True
    finally:
        assert supervisor.stop(timeout=2.0, drain=True)


def test_duplicate_gap_requests_for_same_instrument_are_coalesced():
    entered, release = Event(), Event()
    calls = []
    key, supervisor = _supervisor(
        lambda _descriptor: (entered.set(), release.wait(2.0), {"status": "SNAPSHOT_RECEIVED"})[2],
        lambda instrument: calls.append(instrument) or {"subscription_request_sent": True},
    )
    supervisor.start()
    try:
        assert supervisor.request(key, session_id="s", previous_sequence=1, current_sequence=3)
        assert entered.wait(1.0)
        assert supervisor.request(key, session_id="s", previous_sequence=3, current_sequence=5)
        assert supervisor.snapshot()["metrics"]["coalesced_requests"] == 1
        # Release the blocked snapshot while the worker is still running.
        # stop() intentionally cancels late resubscribe after shutdown starts.
        release.set()
        assert _wait(lambda: calls == [key])
    finally:
        release.set()
        assert supervisor.stop(timeout=2.0, drain=True)
    assert calls == [key]

def test_timed_out_recovery_drain_blocks_restart_until_worker_exits():
    entered, release = Event(), Event()
    key, supervisor = _supervisor(
        lambda _descriptor: (entered.set(), release.wait(2.0), {"status": "SNAPSHOT_RECEIVED"})[2],
        lambda _instrument: {"subscription_request_sent": True},
    )
    supervisor.start()
    assert supervisor.request(key, session_id="s", previous_sequence=1, current_sequence=3)
    assert entered.wait(1.0)
    assert supervisor.stop(timeout=0.01, drain=True) is False
    try:
        supervisor.start()
    except RuntimeError as exc:
        assert "still draining" in str(exc)
    else:
        raise AssertionError("recovery supervisor must reject restart while worker is alive")
    release.set()
    assert _wait(lambda: not supervisor.snapshot()["worker_alive"])
    supervisor.start()
    assert supervisor.stop(timeout=1.0, drain=True) is True



def test_recovery_ignores_queued_observations_and_unconfirmed_snapshot():
    entered, release = Event(), Event()

    def resubscribe(_key):
        entered.set()
        assert release.wait(2.0)
        return {"subscription_request_sent": True}

    key, supervisor = _supervisor(
        lambda _descriptor: {"status": "ERROR", "ltp": 999},
        resubscribe,
    )
    supervisor.start()
    try:
        assert supervisor.request(key, session_id="s", previous_sequence=1, current_sequence=3)
        assert entered.wait(1.0)
        queued = SimpleNamespace(ltp=100, received_at_wall_ns=time_ns())
        supervisor.observe_live(key, session_id="s", sequence_status="CONTIGUOUS", record=queued)
        assert supervisor.snapshot()["by_instrument"][key.value]["status"] == "RESUBSCRIBE_PENDING"
        release.set()
        assert _wait(lambda: supervisor.snapshot()["by_instrument"][key.value]["status"]
                     == "RESUBSCRIBE_SENT_WAITING_FOR_LIVE_OBSERVATION")
        state = supervisor.snapshot()["by_instrument"][key.value]
        assert state["snapshot_status"] == "SNAPSHOT_UNAVAILABLE"
        assert state["snapshot"] is None
        supervisor.observe_live(key, session_id="s", sequence_status="CONTIGUOUS", record=queued)
        supervisor.observe_live(key, session_id="s", sequence_status="CONTIGUOUS", record=SimpleNamespace(ltp=101))
        assert supervisor.snapshot()["by_instrument"][key.value]["status"] == "RESUBSCRIBE_SENT_WAITING_FOR_LIVE_OBSERVATION"
        metrics = supervisor.snapshot()["metrics"]
        assert metrics["pre_resubscribe_observations_ignored"] == 1
        assert metrics["unverifiable_receive_time_ignored"] == 1
        supervisor.observe_live(key, session_id="s", sequence_status="CONTIGUOUS",
                                record=SimpleNamespace(ltp=102, received_at_wall_ns=time_ns()))
        state = supervisor.snapshot()["by_instrument"][key.value]
        assert state["status"] == "LIVE_OBSERVATION_RESUMED_GAP_UNRECOVERED"
        assert state["gap_recovered"] is False
    finally:
        release.set()
        assert supervisor.stop()



def test_shutdown_during_snapshot_prevents_late_resubscribe():
    entered, release = Event(), Event()
    resubscribed = []

    def blocked_snapshot(_descriptor):
        entered.set()
        assert release.wait(2.0)
        return {"status": "SNAPSHOT_RECEIVED"}

    key, supervisor = _supervisor(
        blocked_snapshot,
        lambda instrument: resubscribed.append(instrument) or {
            "subscription_request_sent": True,
        },
    )
    supervisor.start()
    assert supervisor.request(key, session_id="s", previous_sequence=1, current_sequence=3)
    assert entered.wait(1.0)
    try:
        # A timed-out stop must not allow a late subscription after release.
        assert supervisor.stop(timeout=0.01, drain=False) is False
    finally:
        release.set()
    assert supervisor.stop(timeout=2.0, drain=False) is True
    assert resubscribed == []


def test_shutdown_during_snapshot_rate_limit_prevents_provider_call():
    entered, release = Event(), Event()
    calls = []
    key, supervisor = _supervisor(
        lambda _descriptor: calls.append("snapshot") or {"status": "SNAPSHOT_RECEIVED"},
        lambda _key: calls.append("resubscribe") or {"subscription_request_sent": True},
    )

    def wait_for_slot():
        entered.set()
        assert release.wait(2.0)

    supervisor._wait_for_snapshot_slot = wait_for_slot
    supervisor.start()
    assert supervisor.request(key, session_id="s", previous_sequence=1, current_sequence=3)
    assert entered.wait(1.0)
    try:
        assert supervisor.stop(timeout=0.01, drain=False) is False
    finally:
        release.set()
    assert supervisor.stop(timeout=2.0, drain=False) is True
    assert calls == []
