import pytest

from app.market_data.shared_index_recovery_health import degraded_event_transport_lanes


def _healthy_transport():
    return {
        "enabled": True,
        "lanes": {
            "spot": {"status": "RUNNING"},
            "options": {"status": "RUNNING"},
            "futures": {"status": "RUNNING"},
        },
    }


def test_all_three_explicitly_running_lanes_are_healthy():
    assert degraded_event_transport_lanes(_healthy_transport()) == {}


@pytest.mark.parametrize(
    ("lane", "status"),
    [
        ("spot", "DEGRADED_OVERFLOW"),
        ("options", "DEGRADED_HANDLER"),
        ("futures", "DEGRADED_WORKER_EXIT"),
        ("spot", None),
    ],
)
def test_any_non_running_lane_requires_supervisor_recovery(lane, status):
    health = _healthy_transport()
    health["lanes"][lane]["status"] = status
    assert lane in degraded_event_transport_lanes(health)


def test_missing_expected_lane_is_not_mistaken_for_healthy():
    health = _healthy_transport()
    del health["lanes"]["options"]
    assert degraded_event_transport_lanes(health) == {"options": "MISSING_OR_INVALID"}


@pytest.mark.parametrize(
    "transport",
    [
        None,
        {},
        {"enabled": False, "lanes": {}},
        {"enabled": True},
        {"enabled": True, "lanes": None},
    ],
)
def test_incomplete_transport_snapshot_fails_closed(transport):
    assert degraded_event_transport_lanes(transport)


def test_unexpected_lane_is_reported_as_degraded():
    health = _healthy_transport()
    health["lanes"]["equities"] = {"status": "RUNNING"}
    assert degraded_event_transport_lanes(health) == {
        "unexpected:equities": "UNEXPECTED_LANE"
    }

def test_truthy_non_boolean_enabled_flag_is_not_accepted_as_running():
    health = _healthy_transport()
    health["enabled"] = 1
    assert degraded_event_transport_lanes(health) == {
        "transport": "STOPPED_OR_DISABLED"
    }
