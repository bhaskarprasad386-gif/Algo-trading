"""Acceptance for the consolidated dashboard transport (no market/order I/O)."""
import json
from types import SimpleNamespace

from app import main


def test_dashboard_push_reuses_one_bounded_telemetry_snapshot(monkeypatch):
    main.dashboard_operations.snapshot_cache.clear()
    calls = []
    def health_snapshot(*, lightweight_transport):
        assert lightweight_transport is True
        calls.append("shared")
        return {
            "enabled": True, "state": {"accepted_ticks": 8, "max_age_seconds": 5},
            "lifecycle": {"shared_websocket": {
                "active_instruments": 52, "required_socket_groups": ["3:0", "3:1", "3:2"],
                "required_socket_group_count": 3, "connected_groups": ["3:0", "3:1", "3:2"],
                "socket_groups": 3, "subscription_counts_by_group": {"3:0": 27, "3:1": 23, "3:2": 2},
                "subscription_roster": [{"token": "not-for-dashboard"}],
            }},
            "event_transport": {"lanes": {}},
            "records": [{"forbidden": "decorated quote"}],
        }
    def spot_snapshot():
        calls.append("spot")
        return {"enabled": True, "records": []}
    def iv_health(shared):
        calls.append("iv")
        assert shared["enabled"]
        return {"health": {"status": "RUNNING"}}
    runner = SimpleNamespace(health_snapshot=health_snapshot, dashboard_spot_snapshot=spot_snapshot)
    monkeypatch.setattr(main, "shared_index_market_data_runner", runner)
    monkeypatch.setattr(main, "iv_skew_flip_runtime", SimpleNamespace(dashboard_health=iv_health))
    try:
        first = main.dashboard_operations()
        frame = json.loads(main._build_dashboard_snapshot_frame()[0])
        assert frame["operations"]["checked_at"] == first["checked_at"]
        assert calls == ["shared", "iv", "spot"]
        assert frame["operations"]["schema_version"] == 1
        assert frame["operations"]["iv_runner"]["health"]["status"] == "RUNNING"
        assert "records" not in frame["operations"]["shared_runner"]
        assert "subscription_roster" not in frame["operations"]["shared_runner"]["lifecycle"]["shared_websocket"]
        assert frame["operations"]["live_orders"] == "OFF"
    finally:
        main.dashboard_operations.snapshot_cache.clear()


def test_dashboard_transport_keeps_heartbeat_when_operations_fail(monkeypatch):
    def unavailable():
        raise RuntimeError("snapshot failed")
    monkeypatch.setattr(main, "dashboard_operations", unavailable)
    frame = json.loads(main._build_dashboard_snapshot_frame()[0])
    assert frame["type"] == "dashboard_snapshot"
    assert frame["operations"]["status"] == "UNAVAILABLE"
    assert "checked_at" not in frame["operations"]
    assert frame["live_orders"] == "OFF"


def test_nonfinite_operations_do_not_drop_browser_heartbeat(monkeypatch):
    monkeypatch.setattr(main, "dashboard_operations", lambda: {"schema_version": 1, "bad_value": float("nan")})
    frame = json.loads(main._build_dashboard_snapshot_frame()[0])
    assert frame["operations"] == {"schema_version": 1, "status": "UNAVAILABLE", "error_type": "INVALID_TELEMETRY"}
