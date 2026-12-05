"""Cross-engine acceptance contract for isolated Model IV and Greeks workers.

These tests deliberately compare protocol shape and provenance semantics without
coupling the engines' distinct numerical result fields.
"""
import time

import pytest

from app.analytics.model_greeks import run_model_greeks
from app.analytics.model_iv import black_scholes_price
from app.analytics.model_iv_worker import run_model_iv


def _engine_payloads():
    timestamp = 1_800_000_000_000_000_123
    iv_premium = black_scholes_price(
        "CE", 25000, 25000, 14 / 365, 0.22, 0.06, 0.01
    )
    common_rows = [
        {
            "contract_id": "NIFTY-25000-CE",
            "source_timestamp_ns": timestamp,
            "option_type": "CE",
            "spot": 25000,
            "strike": 25000,
            "years_to_expiry": 14 / 365,
        },
        {
            "contract_id": "NIFTY-25100-PE",
            "source_timestamp_ns": timestamp + 1,
            "option_type": "PE",
            "spot": 25000,
            "strike": 25100,
            "years_to_expiry": 14 / 365,
        },
        {
            "contract_id": "NIFTY-25200-CE",
            "source_timestamp_ns": timestamp + 2,
            "option_type": "CE",
            "spot": 25000,
            "strike": 25200,
            "years_to_expiry": 14 / 365,
        },
    ]
    iv_rows = [
        {**common_rows[0], "premium": iv_premium},
        {**common_rows[1], "premium": -1},
        {**common_rows[2], "premium": iv_premium},
    ]
    greeks_rows = [
        {**common_rows[0], "volatility": 0.22},
        {**common_rows[1], "volatility": 0},
        {**common_rows[2], "volatility": 0.24},
    ]
    # Duplicate identity must be rejected before row-specific semantics in
    # both engines, with only validated source provenance echoed.
    iv_rows.append({**iv_rows[0], "option_type": "NOT-AN-OPTION"})
    greeks_rows.append({**greeks_rows[0], "option_type": "NOT-AN-OPTION"})
    return [
        (
            "app.analytics.model_iv_worker:run_model_iv",
            run_model_iv,
            {
                "risk_free_rate": 0.06,
                "dividend_yield": 0.01,
                "contracts": iv_rows,
            },
        ),
        (
            "app.analytics.model_greeks:run_model_greeks",
            run_model_greeks,
            {
                "risk_free_rate": 0.06,
                "dividend_yield": 0.01,
                "contracts": greeks_rows,
            },
        ),
    ]


@pytest.mark.parametrize("handler_path,worker,payload", _engine_payloads())
def test_model_engines_share_row_accounting_and_provenance_contract(
    handler_path, worker, payload
):
    del handler_path
    result = worker(payload)

    assert result["accepted"] == 4
    assert result["succeeded"] == 2
    assert result["failed"] == 2
    assert result["succeeded"] + result["failed"] == result["accepted"]
    rows = result["results"]
    assert [row["index"] for row in rows] == [0, 1, 2, 3]
    assert [row["status"] for row in rows] == ["ok", "invalid", "ok", "invalid"]

    for index, row in enumerate(rows):
        assert row["contract_id"] == payload["contracts"][index]["contract_id"]
        assert row["source_timestamp_ns"] == payload["contracts"][index]["source_timestamp_ns"]
    assert "duplicate contract_id" in rows[3]["error"]


@pytest.mark.parametrize("handler_path,worker,payload", _engine_payloads())
def test_model_engines_preserve_contract_accounting_across_spawned_ipc(
    handler_path, worker, payload
):
    del worker
    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    supervisor = IsolatedAnalyticsProcessSupervisor(
        handler_path,
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=0,
            startup_timeout_seconds=5,
            shutdown_timeout_seconds=2,
            max_payload_bytes=64 * 1024,
            max_result_bytes=64 * 1024,
        ),
    )
    try:
        assert supervisor.start()
        job_id = supervisor.submit(payload)
        assert job_id is not None

        deadline = time.monotonic() + 8
        envelopes = []
        while time.monotonic() < deadline and not envelopes:
            envelopes = supervisor.poll_results(limit=4)
            if not envelopes:
                time.sleep(0.01)

        assert len(envelopes) == 1
        envelope = envelopes[0]
        assert envelope["job_id"] == job_id
        assert envelope["ok"] is True
        value = envelope["value"]
        assert value["accepted"] == 4
        assert value["succeeded"] == 2
        assert value["failed"] == 2
        assert [row["index"] for row in value["results"]] == [0, 1, 2, 3]
        assert [row["status"] for row in value["results"]] == [
            "ok", "invalid", "ok", "invalid"
        ]
        assert value["results"][3]["contract_id"] == "NIFTY-25000-CE"
        assert value["results"][3]["source_timestamp_ns"] == 1_800_000_000_000_000_123
        assert "duplicate contract_id" in value["results"][3]["error"]
        assert supervisor.snapshot()["outstanding_jobs"] == 0
    finally:
        supervisor.stop(timeout=2)
