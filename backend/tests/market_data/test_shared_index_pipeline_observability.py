from app.market_data.shared_index_market_data_runner import _pipeline_observability_snapshot


def test_pipeline_observability_reconciles_stage_counters_without_calling_backlog_loss():
    state = {
        "accepted_ticks": 12,
        "durable_admitted_ticks": 13,
        "durable_admission_errors": 0,
        "durable_admission_rejected": 1,
        "journaled_not_live_published_ticks": 1,
        "journaled_not_live_published_by_reason": {"retired_instrument": 1},
    }
    transport = {
        "enabled": True,
        "lanes": {
            "spot": {"status": "RUNNING", "accepted": 5, "processed": 4, "in_flight": 1, "queue_depth": 2},
            "options": {"status": "RUNNING", "accepted": 7, "processed": 7, "in_flight": 0, "queue_depth": 0},
            "futures": {"status": "RUNNING", "accepted": 1, "processed": 1, "in_flight": 0, "queue_depth": 0},
        },
    }
    hub = {
        "enabled": True,
        "consumers": {
            "iv-skew-flip-nifty_weekly": {
                "status": "RUNNING", "accepted": 10, "processed": 8, "rejected": 0,
                "errors": 0, "filtered": 2, "replay_rows": 10, "queue_depth": 1, "in_flight": 1,
            },
            "iv-skew-flip-banknifty_monthly": {
                "status": "RUNNING", "accepted": 9, "processed": 9, "rejected": 0,
                "errors": 0, "filtered": 1, "replay_rows": 10, "queue_depth": 0, "in_flight": 0,
            },
        },
    }

    result = _pipeline_observability_snapshot(state, transport, hub)

    assert result["status"] == "RUNNING"
    assert result["transport"]["accepted"] == 13
    assert result["transport"]["processed"] == 12
    assert result["transport"]["queue_depth"] == 2
    assert result["state_admission"]["durable_admitted_ticks"] == 13
    assert result["state_admission"]["accepted_ticks"] == 12
    assert result["state_admission"]["journaled_not_live_published_ticks"] == 1
    assert result["consumer_hub"]["consumer_count"] == 2
    assert result["consumer_hub"]["filtered"] == 3
    assert result["consumer_hub"]["replay_rows"] == 20
    assert result["interpretation"]["transport_backlog"] == 3
    assert result["interpretation"]["consumer_backlog"] == 2
    assert result["interpretation"]["consumer_filtered_rows_are_expected_policy_exclusions"] is True
    assert "loss" in result["semantics"]


def test_pipeline_observability_surfaces_degraded_lane_and_failed_consumer():
    result = _pipeline_observability_snapshot(
        {"accepted_ticks": 0, "durable_admitted_ticks": 0, "durable_admission_errors": 2},
        {
            "enabled": True,
            "lanes": {
                "spot": {"status": "RUNNING"},
                "options": {"status": "DEGRADED_HANDLER", "handler_errors": 1},
                "futures": {"status": "RUNNING"},
            },
        },
        {
            "enabled": True,
            "consumers": {
                "iv-skew-flip-nifty_weekly": {"status": "FAILED"},
                "iv-skew-flip-banknifty_monthly": {"status": "RUNNING"},
            },
        },
    )

    assert result["status"] == "DEGRADED"
    assert result["transport"]["degraded_lanes"] == ["options"]
    assert result["transport"]["handler_errors"] == 1
    assert result["consumer_hub"]["failed_consumers"] == ["iv-skew-flip-nifty_weekly"]
    assert result["state_admission"]["admission_errors"] == 2


def test_pipeline_observability_handles_missing_optional_layers():
    result = _pipeline_observability_snapshot({}, {}, {})

    assert result["status"] == "STOPPED"
    assert result["transport"]["accepted"] == 0
    assert result["consumer_hub"]["consumer_count"] == 0
    assert result["interpretation"]["transport_backlog"] == 0
