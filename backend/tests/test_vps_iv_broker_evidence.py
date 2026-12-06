"""Exercise the actual Python evidence formatter embedded in the read-only probe."""
from __future__ import annotations

import json
import textwrap
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


WORKFLOW = (Path(__file__).resolve().parents[2] / ".github/workflows/vps-health-probe.yml").read_text(encoding="utf-8")
FORMATTER = textwrap.dedent(
    WORKFLOW[WORKFLOW.index("          def iv_broker_evidence("):WORKFLOW.index("          import time\n          print(\"IV_BROKER_EVIDENCE=")]
)
_NAMESPACE = {}
exec(compile(FORMATTER, "vps-health-probe:iv_broker_evidence", "exec"), _NAMESPACE)
evidence = _NAMESPACE["iv_broker_evidence"]


def observed_ns(day=7, hour=10, minute=0):
    return int(datetime(2026, 12, day, hour, minute, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()) * 1_000_000_000


def healthy(now):
    groups = ["3:0", "3:1", "3:2"]
    worker = {
        "status": "RUNNING", "source": "ANGEL_ONE_OPTION_GREEKS",
        "cadence_seconds": 30.0, "max_age_seconds": 90.0,
        "rest_calls_from_websocket_callback": 0, "chains": {},
    }
    runtime = {"status": "RUNNING", "broker_iv": worker, "option_chains": {}}
    for stream, symbol, expiry, count in (
        ("NIFTY_WEEKLY", "NIFTY", "2026-12-08", 26),
        ("BANKNIFTY_MONTHLY", "BANKNIFTY", "2026-12-29", 22),
    ):
        runtime["option_chains"][stream] = {
            "universe_tokens": count, "expiry_selection": {"selected_expiry": expiry},
        }
        worker["chains"][stream] = {
            "status": "LIVE", "source": "ANGEL_ONE", "underlying": symbol, "expiry": expiry,
            "expected_contracts": count, "fresh_contracts": count, "available_contracts": count,
            "missing_contracts": 0, "response_rows": count, "consecutive_failures": 0,
            "error": None, "error_category": None, "broker_error_code": None,
            "last_attempt_at_ns": now - 3_000_000_000,
            "captured_at_ns": now - 2_000_000_000,
            "last_success_at_ns": now - 2_000_000_000, "request_in_flight": False,
        }
    return {"status": "ok", "desired_state": "ON", "orders_enabled": False,
            "shared_runner_connected": True, "shared_runner_ready": True, "runtime": runtime,
            "shared_runner": {"lifecycle": {"shared_websocket": {
                "required_socket_groups": groups[:], "connected_groups": groups[:],
            }}}}


def bank_chain(payload):
    return payload["runtime"]["broker_iv"]["chains"]["BANKNIFTY_MONTHLY"]


class VpsIVBrokerEvidenceTests(unittest.TestCase):
    def test_complete_sample_uses_only_existing_status_request(self):
        now = observed_ns()
        result = evidence(healthy(now), now, "200")
        self.assertEqual(result["sample_status"], "PASS")
        self.assertEqual(result["chains"]["NIFTY_WEEKLY"]["fresh_contracts"], 26)
        self.assertEqual(result["chains"]["BANKNIFTY_MONTHLY"]["fresh_contracts"], 22)
        self.assertEqual(WORKFLOW.count("http://127.0.0.1:8000/api/v1/scanner/iv-skew-flip/status"), 1)

    def test_no_data_and_recovery_are_reported_without_raw_broker_messages(self):
        now = observed_ns()
        payload = healthy(now)
        chain = bank_chain(payload)
        chain.update(status="ERROR", error_category="BROKER_NO_DATA", broker_error_code="AB9019",
                     error_message="sensitive-marker", error="NoData", consecutive_failures=2,
                     fresh_contracts=0, available_contracts=0, missing_contracts=22,
                     captured_at_ns=None, request_in_flight=True)
        failed = evidence(payload, now, "200")
        self.assertEqual(failed["sample_status"], "NOT_READY")
        bank = failed["chains"]["BANKNIFTY_MONTHLY"]
        self.assertEqual(bank["broker_error_code"], "AB9019")
        self.assertEqual(bank["consecutive_failures"], 2)
        self.assertEqual(failed["chains"]["NIFTY_WEEKLY"]["status"], "LIVE")
        self.assertNotIn("sensitive-marker", json.dumps(failed))
        self.assertEqual(evidence(healthy(now), now, "200")["sample_status"], "PASS")

    def test_old_missing_future_and_inflight_captures_never_pass(self):
        now = observed_ns()
        for updates in (
            {"captured_at_ns": None},
            {"captured_at_ns": now - 91_000_000_000, "last_success_at_ns": now - 91_000_000_000, "last_attempt_at_ns": now - 92_000_000_000},
            {"captured_at_ns": now + 1, "last_success_at_ns": now + 1},
            {"request_in_flight": True},
            {"last_success_at_ns": now - 3_000_000_000},
            {"last_attempt_at_ns": None},
        ):
            with self.subTest(updates=updates):
                payload = healthy(now)
                bank_chain(payload).update(updates)
                self.assertEqual(evidence(payload, now, "200")["sample_status"], "NOT_READY")

    def test_expiry_and_roster_mismatch_or_malformed_counts_never_pass(self):
        now = observed_ns()
        for updates in (
            {"expiry": "2026-12-08"}, {"expected_contracts": 14},
            {"fresh_contracts": 21}, {"available_contracts": 21}, {"missing_contracts": 1},
            {"response_rows": 0}, {"consecutive_failures": False},
            {"fresh_contracts": 22.0}, {"underlying": "NIFTY"}, {"error_category": "NETWORK_ERROR"},
            {"broker_error_code": "AB9019"},
        ):
            with self.subTest(updates=updates):
                payload = healthy(now)
                bank_chain(payload).update(updates)
                self.assertEqual(evidence(payload, now, "200")["sample_status"], "NOT_READY")
        payload = healthy(now)
        payload["runtime"]["option_chains"]["BANKNIFTY_MONTHLY"]["universe_tokens"] = 14
        self.assertEqual(evidence(payload, now, "200")["sample_status"], "NOT_READY")

    def test_missing_diagnostics_and_unsafe_runtime_never_pass(self):
        now = observed_ns()
        self.assertEqual(evidence({}, now, "200")["sample_status"], "NOT_READY")
        for changes in ({"orders_enabled": True}, {"orders_enabled": None},
                        {"desired_state": "OFF"}, {"shared_runner_ready": False},
                        {"shared_runner_connected": False}):
            payload = healthy(now)
            payload.update(changes)
            self.assertEqual(evidence(payload, now, "200")["sample_status"], "NOT_READY")
        self.assertEqual(evidence(healthy(now), now, "503")["sample_status"], "NOT_READY")
        payload = healthy(now)
        payload["shared_runner"]["lifecycle"]["shared_websocket"]["connected_groups"].append("3:3")
        self.assertEqual(evidence(payload, now, "200")["sample_status"], "NOT_READY")

    def test_worker_invalid_cadence_or_callback_rest_never_pass(self):
        now = observed_ns()
        for changes in ({"rest_calls_from_websocket_callback": 1}, {"rest_calls_from_websocket_callback": False},
                        {"cadence_seconds": float("nan")}, {"max_age_seconds": float("inf")},
                        {"cadence_seconds": 0}, {"status": "STOPPED"}):
            payload = healthy(now)
            payload["runtime"]["broker_iv"].update(changes)
            self.assertEqual(evidence(payload, now, "200")["sample_status"], "NOT_READY")

    def test_off_market_window_cannot_produce_pass(self):
        for now in (observed_ns(day=6), observed_ns(hour=8), observed_ns(hour=16)):
            self.assertEqual(evidence(healthy(now), now, "200")["sample_status"], "OFF_MARKET_WINDOW")

    def test_prior_expiry_is_not_accepted_even_if_identity_matches(self):
        now = observed_ns()
        payload = healthy(now)
        bank_chain(payload)["expiry"] = "2026-11-30"
        payload["runtime"]["option_chains"]["BANKNIFTY_MONTHLY"]["expiry_selection"]["selected_expiry"] = "2026-11-30"
        self.assertEqual(evidence(payload, now, "200")["sample_status"], "NOT_READY")


if __name__ == "__main__":
    unittest.main()
