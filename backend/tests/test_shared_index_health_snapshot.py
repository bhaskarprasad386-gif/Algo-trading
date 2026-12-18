from __future__ import annotations

from threading import Condition, RLock
from time import time_ns
from types import SimpleNamespace

from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner


class _SnapshotRecord:
    def __init__(self, underlying: str, instrument_type: str, timestamp_ns: int):
        self.underlying = underlying
        self.instrument_type = instrument_type
        self.timestamp_ns = timestamp_ns

    def as_dict(self):
        return {"underlying": self.underlying, "instrument_type": self.instrument_type}


def test_state_snapshot_groups_freshness_by_index_and_instrument_family() -> None:
    now = time_ns()
    state = SharedIndexMarketDataState(max_age_seconds=5)
    state._latest = {
        "nifty-spot": _SnapshotRecord("NIFTY", "index", now),
        "nifty-option": _SnapshotRecord("NIFTY", "option", now - 6_000_000_000),
        "bank-future": _SnapshotRecord("BANKNIFTY", "future", now),
    }

    snapshot = state.snapshot()
    groups = snapshot["feed_health_by_group"]

    assert groups["NIFTY:index"]["count"] == 1
    assert groups["NIFTY:index"]["fresh_count"] == 1
    assert groups["NIFTY:option"]["count"] == 1
    assert groups["NIFTY:option"]["stale_count"] == 1
    assert groups["BANKNIFTY:future"]["fresh_count"] == 1
    assert snapshot["instrument_count"] == 3
    assert snapshot["fresh_count"] == 2
    assert groups["NIFTY:option"]["ce_count"] == 0
    assert groups["NIFTY:option"]["pe_count"] == 0


def _healthy_transport_snapshot() -> dict:
    return {
        "enabled": True,
        "lanes": {
            lane: {"status": "RUNNING"}
            for lane in ("spot", "options", "futures")
        },
    }


def _ready_runner_fixture() -> SharedIndexMarketDataRunner:
    """Construct an isolated runner with its actual lifecycle/transport contract."""
    runner = object.__new__(SharedIndexMarketDataRunner)
    runner._lock = RLock()
    runner._ingress_condition = Condition(RLock())
    runner._running = True
    runner._run_generation = 1
    runner._event_transport = SimpleNamespace(snapshot=_healthy_transport_snapshot)
    runner._started_at = "2026-11-26T09:00:00+05:30"
    runner._start_error = None
    runner._bootstrap_options_done = True
    runner._master_refresh_error = None
    runner._master_last_refresh_at = "2026-11-26T09:00:00+05:30"
    runner._master_refresh_inflight = False
    runner._master_refresh_interval_seconds = 3600
    runner._spot_records = {
        "NIFTY": SimpleNamespace(ltp=26000.0, timestamp_ns=time_ns()),
        "BANKNIFTY": SimpleNamespace(ltp=59000.0, timestamp_ns=time_ns()),
    }

    groups = {}
    for underlying, option_count in (("NIFTY", 26), ("BANKNIFTY", 22)):
        for kind, count in (("index", 1), ("future", 1), ("option", option_count)):
            groups[underlying + ":" + kind] = {"count": count, "fresh_count": count, "stale_count": 0, "max_age_seconds": 0.1}
            if kind == "option":
                groups[underlying + ":" + kind].update({
                    "ce_count": option_count // 2, "pe_count": option_count // 2,
                    "ce_fresh_count": option_count // 2, "pe_fresh_count": option_count // 2,
                })

    class FakeState:
        def snapshot(self):
            return {"instrument_count": 52, "fresh_count": 52, "feed_health_by_group": groups}

    class FakeLifecycle:
        def snapshot(self, *, lightweight_transport=False):
            return {
                "spot_active": True, "spot_instruments": 2,
                "futures_active": True, "futures_instruments": 2,
                "options_active": True, "options_instruments": 48,
                "shared_websocket": {"socket_health_by_group": {"3:0": {"connected": True}}},
            }

    runner.state = FakeState()
    runner.lifecycle = FakeLifecycle()
    return runner


def test_runner_health_snapshot_is_lightweight_and_reports_ready_universe() -> None:
    runner = _ready_runner_fixture()
    snapshot = runner.health_snapshot()

    assert snapshot["enabled"] is True
    assert snapshot["control_worker"]["status"] == "UNAVAILABLE"
    assert snapshot["live_data_ready"] is True
    assert snapshot["universe_coverage"]["complete"] is True
    assert snapshot["latest_spots"]["NIFTY"]["price"] == 26000.0
    assert snapshot["feed_health_by_group"]["BANKNIFTY:option"]["count"] == 22
    assert snapshot["readiness"]["core_market_data_fresh"] is True
    assert snapshot["readiness"]["option_activity_fresh"] is True
    assert snapshot["core_market_data_ready"] is True
    assert snapshot["readiness_reason"] == "READY"
    assert snapshot["readiness"]["snapshot_consistent"] is True
    assert snapshot["readiness"]["transport_ready"] is True
    assert snapshot["readiness"]["data_freshness_status"] == "FRESH"
    assert snapshot["pipeline_observability"]["status"] == "RUNNING"
    assert snapshot["option_quote_coverage"] == {
        "fresh": 48, "total": 48, "stale": 0, "complete": True, "percentage": 100.0,
    }
    assert "records" not in snapshot
    assert "option_flow_aggregates" not in snapshot



def test_runner_health_snapshot_fences_overflow_even_with_all_quotes_fresh() -> None:
    runner = _ready_runner_fixture()
    transport = _healthy_transport_snapshot()
    transport["lanes"]["options"]["status"] = "DEGRADED_OVERFLOW"
    runner._event_transport = SimpleNamespace(snapshot=lambda: transport)

    snapshot = runner.health_snapshot(lightweight_transport=True)

    assert snapshot["all_records_fresh"] is True
    assert snapshot["option_quote_coverage"]["fresh"] == 48
    assert snapshot["live_data_ready"] is False
    assert snapshot["core_market_data_ready"] is False
    assert snapshot["readiness_reason"] == "EVENT_TRANSPORT_DEGRADED"
    assert snapshot["readiness"]["snapshot_consistent"] is True
    assert snapshot["readiness"]["transport_ready"] is False
    assert snapshot["readiness"]["degraded_transport_lanes"] == {
        "options": "DEGRADED_OVERFLOW",
    }
    assert snapshot["pipeline_observability"]["status"] == "DEGRADED"
    assert snapshot["pipeline_observability"]["transport"]["degraded_lanes"] == ["options"]


def test_pipeline_health_agrees_with_readiness_for_stopped_and_missing_lanes() -> None:
    runner = _ready_runner_fixture()
    transport = _healthy_transport_snapshot()
    transport["lanes"]["options"]["status"] = "STOPPED"
    del transport["lanes"]["futures"]
    runner._event_transport = SimpleNamespace(snapshot=lambda: transport)

    snapshot = runner.health_snapshot()

    assert snapshot["live_data_ready"] is False
    assert snapshot["readiness"]["degraded_transport_lanes"] == {
        "options": "STOPPED", "futures": "MISSING_OR_INVALID",
    }
    assert snapshot["pipeline_observability"]["status"] == "DEGRADED"
    assert snapshot["pipeline_observability"]["transport"]["degraded_lanes"] == [
        "futures", "options",
    ]


def test_pipeline_health_distinguishes_intentional_shutdown_from_failure() -> None:
    runner = _ready_runner_fixture()
    runner._running = False
    transport = _healthy_transport_snapshot()
    transport["enabled"] = False
    for lane in transport["lanes"].values():
        lane["status"] = "STOPPED"
    runner._event_transport = SimpleNamespace(snapshot=lambda: transport)

    snapshot = runner.health_snapshot()

    assert snapshot["live_data_ready"] is False
    assert snapshot["readiness_reason"] == "RUNNER_STOPPED"
    assert snapshot["pipeline_observability"]["status"] == "STOPPED"
    assert snapshot["pipeline_observability"]["transport"]["degraded_lanes"] == []


def test_runner_health_snapshot_fences_missing_transport_even_when_running() -> None:
    runner = _ready_runner_fixture()
    del runner._event_transport

    snapshot = runner.health_snapshot()

    assert snapshot["enabled"] is True
    assert snapshot["live_data_ready"] is False
    assert snapshot["core_market_data_ready"] is False
    assert snapshot["readiness_reason"] == "EVENT_TRANSPORT_DEGRADED"
    assert snapshot["readiness"]["transport_ready"] is False
    assert snapshot["readiness"]["degraded_transport_lanes"] == {
        "transport": "STOPPED_OR_DISABLED",
    }


def test_runner_health_snapshot_fences_restart_during_diagnostic_sample() -> None:
    runner = _ready_runner_fixture()

    def snapshot_during_restart():
        with runner._lock:
            # Simulate a completed stop/start while diagnostics are collecting.
            # The running flag alone cannot expose this ownership transition.
            runner._run_generation += 2
        return _healthy_transport_snapshot()

    runner._event_transport = SimpleNamespace(snapshot=snapshot_during_restart)
    snapshot = runner.health_snapshot()

    assert snapshot["enabled"] is True
    assert snapshot["readiness"]["transport_ready"] is True
    assert snapshot["readiness"]["snapshot_consistent"] is False
    assert snapshot["live_data_ready"] is False
    assert snapshot["core_market_data_ready"] is False
    assert snapshot["readiness_reason"] == "RUNNER_TRANSITION"

    runner._event_transport = SimpleNamespace(snapshot=_healthy_transport_snapshot)
    resampled = runner.health_snapshot()
    assert resampled["readiness"]["snapshot_consistent"] is True
    assert resampled["live_data_ready"] is True
    assert resampled["readiness_reason"] == "READY"


def test_runner_instrument_rows_snapshot_is_copy_only_and_does_not_trigger_download() -> None:
    runner = object.__new__(SharedIndexMarketDataRunner)
    runner._lock = RLock()
    runner._rows = ({"symbol": "NIFTY", "token": "99926000"},)

    snapshot = runner.instrument_rows_snapshot()
    assert snapshot == ({"symbol": "NIFTY", "token": "99926000"},)
    assert snapshot[0] is not runner._rows[0]

    snapshot[0]["symbol"] = "MUTATED"
    assert runner._rows[0]["symbol"] == "NIFTY"




def test_runner_health_ready_when_illiquid_options_are_stale_but_both_sides_are_live() -> None:
    runner = object.__new__(SharedIndexMarketDataRunner)
    runner._lock = RLock()
    runner._ingress_condition = Condition(RLock())
    runner._running = True
    runner._run_generation = 1
    runner._event_transport = SimpleNamespace(snapshot=_healthy_transport_snapshot)
    runner._started_at = "2026-11-26T09:00:00+05:30"
    runner._start_error = None
    runner._bootstrap_options_done = True
    runner._master_refresh_error = None
    runner._master_last_refresh_at = None
    runner._spot_records = {
        "NIFTY": SimpleNamespace(ltp=26000.0, timestamp_ns=time_ns()),
        "BANKNIFTY": SimpleNamespace(ltp=59000.0, timestamp_ns=time_ns()),
    }
    groups = {}
    for underlying in ("NIFTY", "BANKNIFTY"):
        groups[f"{underlying}:index"] = {"count": 1, "fresh_count": 1, "stale_count": 0}
        groups[f"{underlying}:future"] = {"count": 1, "fresh_count": 1, "stale_count": 0}
        groups[f"{underlying}:option"] = {
            # BANKNIFTY has two subscribed contracts that have not emitted a
            # tick yet. Observed tick coverage must not masquerade as ownership.
            "count": 22 if underlying == "BANKNIFTY" else 26,
            "fresh_count": 20 if underlying == "BANKNIFTY" else 25,
            "stale_count": 2 if underlying == "BANKNIFTY" else 1,
            "ce_count": 11, "pe_count": 11,
            "ce_fresh_count": 10 if underlying == "BANKNIFTY" else 12,
            "pe_fresh_count": 10 if underlying == "BANKNIFTY" else 13,
        }

    class FakeState:
        def snapshot(self):
            return {"instrument_count": 52, "fresh_count": 49, "feed_health_by_group": groups}

    class FakeLifecycle:
        def snapshot(self, *, lightweight_transport=False):
            return {
                "spot_active": True, "spot_instruments": 2,
                "futures_active": True, "futures_instruments": 2,
                "options_active": True, "options_instruments": 48,
                "shared_websocket": {"socket_health_by_group": {"3:0": {"connected": True}}},
            }

    runner.state = FakeState()
    runner.lifecycle = FakeLifecycle()
    snapshot = runner.health_snapshot()

    assert snapshot["all_records_fresh"] is False
    assert snapshot["readiness"]["transport_ready"] is True
    assert snapshot["readiness"]["snapshot_consistent"] is True
    assert snapshot["readiness"]["data_freshness_status"] == "PARTIAL"
    assert snapshot["control_worker"]["status"] == "UNAVAILABLE"
    assert snapshot["live_data_ready"] is True
    assert snapshot["readiness"]["core_market_data_fresh"] is True
    assert snapshot["readiness"]["option_activity_fresh"] is True
    assert snapshot["readiness"]["subscription_universe_complete"] is True
    assert snapshot["universe_coverage"]["complete"] is False
    assert snapshot["readiness"]["option_side_freshness"]["BANKNIFTY"]["CE"]["fresh"] == 10
    assert snapshot["core_market_data_ready"] is True
    assert snapshot["live_data_ready"] is True
    assert snapshot["option_quote_coverage"] == {
        "fresh": 45, "total": 48, "stale": 3, "complete": False, "percentage": 93.8,
    }


def test_readiness_uses_latest_known_core_and_option_data_without_age_gate() -> None:
    from app.market_data.shared_index_market_data_runner import _readiness_from_groups

    groups = {}
    EXPECTED_COUNTS = {"NIFTY": 26, "BANKNIFTY": 22}
    for underlying in ("NIFTY", "BANKNIFTY"):
        groups[f"{underlying}:index"] = {"count": 1, "fresh_count": 0}
        groups[f"{underlying}:future"] = {"count": 1, "fresh_count": 0}
        groups[f"{underlying}:option"] = {
            "count": EXPECTED_COUNTS[underlying], "fresh_count": 0,
            "ce_count": EXPECTED_COUNTS[underlying] // 2,
            "pe_count": EXPECTED_COUNTS[underlying] // 2,
            "ce_fresh_count": 0, "pe_fresh_count": 0,
        }
    result = _readiness_from_groups(running=True, bootstrap_done=True, universe_complete=True, feed_groups=groups)
    assert result["core_market_data_ready"] is True
    assert result["live_data_ready"] is True
    assert result["option_quote_coverage"] == {
        "fresh": 0, "total": 48, "stale": 48, "complete": False, "percentage": 0.0,
    }

    # If a side has never produced any broker data, it remains unavailable.
    groups["BANKNIFTY:option"]["pe_count"] = 0
    result = _readiness_from_groups(running=True, bootstrap_done=True, universe_complete=True, feed_groups=groups)
    assert result["live_data_ready"] is False
    assert result["readiness_reason"] == "OPTION_ACTIVITY_BELOW_POLICY"


def test_readiness_reports_waiting_only_when_core_data_has_never_arrived() -> None:
    from app.market_data.shared_index_market_data_runner import _readiness_from_groups

    groups = {}
    for underlying in ("NIFTY", "BANKNIFTY"):
        groups[f"{underlying}:index"] = {"count": 1, "fresh_count": 0}
        groups[f"{underlying}:future"] = {"count": 1, "fresh_count": 0}
        groups[f"{underlying}:option"] = {
            "count": 26 if underlying == "NIFTY" else 22,
            "ce_count": 13 if underlying == "NIFTY" else 11,
            "pe_count": 13 if underlying == "NIFTY" else 11,
        }

    groups["BANKNIFTY:future"]["count"] = 0
    waiting = _readiness_from_groups(
        running=True, bootstrap_done=True, universe_complete=True, feed_groups=groups,
    )
    assert waiting["core_market_data_ready"] is False
    assert waiting["readiness_reason"] == "CORE_FEED_DATA_WAITING"

    groups["BANKNIFTY:future"]["count"] = 1
    pending = _readiness_from_groups(
        running=True, bootstrap_done=False, universe_complete=True, feed_groups=groups,
    )
    assert pending["core_market_data_ready"] is True
    assert pending["live_data_ready"] is False
    assert pending["readiness_reason"] == "OPTION_BOOTSTRAP_PENDING"

    incomplete = _readiness_from_groups(
        running=True, bootstrap_done=True, universe_complete=False, feed_groups=groups,
    )
    assert incomplete["core_market_data_ready"] is True
    assert incomplete["live_data_ready"] is False
    assert incomplete["readiness_reason"] == "UNIVERSE_INCOMPLETE"

    stopped = _readiness_from_groups(
        running=False, bootstrap_done=True, universe_complete=True, feed_groups=groups,
    )
    assert stopped["live_data_ready"] is False
    assert stopped["readiness_reason"] == "RUNNER_STOPPED"


def test_option_bootstrap_diagnostics_distinguish_waiting_running_failed_and_subscribed() -> None:
    spots = {
        "NIFTY": {"status": "LIVE"},
        "BANKNIFTY": {"status": "LIVE"},
    }

    waiting = SharedIndexMarketDataRunner._option_bootstrap_status_snapshot(False, spots)
    assert {item["status"] for item in waiting.values()} == {"READY_FOR_BOOTSTRAP"}

    running = SharedIndexMarketDataRunner._option_bootstrap_status_snapshot(
        False, spots, inflight=True, attempts=2,
    )
    assert {item["status"] for item in running.values()} == {"RUNNING"}
    assert all(item["attempts"] == 2 for item in running.values())

    failed = SharedIndexMarketDataRunner._option_bootstrap_status_snapshot(
        False, spots, last_error="LookupError: no active expiry", attempts=3,
    )
    assert {item["status"] for item in failed.values()} == {"FAILED"}
    assert all(item["last_error"] == "LookupError: no active expiry" for item in failed.values())

    subscribed = SharedIndexMarketDataRunner._option_bootstrap_status_snapshot(True, spots)
    assert {item["status"] for item in subscribed.values()} == {"SUBSCRIBED"}


def test_optional_token_coverage_exception_preserves_core_health(monkeypatch) -> None:
    """A diagnostic failure must not turn an otherwise ready runner unhealthy."""
    runner = _ready_runner_fixture()

    def raise_diagnostic_error():
        raise RuntimeError("diagnostic-only failure")

    monkeypatch.setattr(runner, "token_coverage_snapshot", raise_diagnostic_error)
    result = runner.health_snapshot()

    assert result["token_coverage"] == {
        "status": "DIAGNOSTIC_UNAVAILABLE",
        "snapshot_consistent": False,
        "groups": {},
        "broker_acknowledgement_verified": False,
    }
    assert result["core_market_data_ready"] is True
    assert result["readiness_reason"] == "READY"
