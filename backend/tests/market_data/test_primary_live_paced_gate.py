"""Release gate tests for independent primary scanner completion timing."""
from types import SimpleNamespace
from unittest import TestCase

from benchmarks.shared_index_primary_live_qualification import (
    PrimaryLiveLatencyAudit, gate_paced_delivery, gate_profile_delivery,
    requires_independent_primary, MEASUREMENT,
)


def _row(kind, received=1):
    return SimpleNamespace(instrument_type=SimpleNamespace(value=kind),
                           received_at_monotonic_ns=received)


def _projection(expected=3, max_ns=10):
    return {"ready": True, "error": None, "processed": expected, "rejected": 0,
            "overflow": 0, "invalid_clock_count": 0, "over_500ms_count": 0,
            "max_lag_ns": max_ns}


def _consumer(expected=3, max_ns=10):
    return {"status": "RUNNING", "primary_live": True, "accepted": expected,
            "processed": expected, "rejected": 0, "errors": 0,
            "live_receive_to_callback_count": expected,
            "live_receive_to_callback_clock_unavailable": 0,
            "live_receive_to_callback_over_500ms": 0,
            "live_receive_to_callback_max_ns": max_ns}


class PrimaryPacedGateTests(TestCase):
    targets = {"spot": 1, "futures": 1, "options": 1}

    def _audit(self, latencies=(10, 10, 10)):
        audit = PrimaryLiveLatencyAudit()
        for kind, lag in zip(("index", "future", "option"), latencies):
            audit.record_completion(_row(kind), completed_ns=1+lag)
        return audit

    def test_exact_500ms_is_allowed_but_one_nanosecond_over_is_not(self):
        audit = self._audit((500_000_000, 10, 10))
        good = audit.qualify(self.targets, 500, projection=_projection(), consumer=_consumer())
        self.assertEqual(good["violations"], [])
        self.assertEqual(good["measurement"], MEASUREMENT)
        bad = self._audit((500_000_001, 10, 10)).qualify(
            self.targets, 500, projection=_projection(), consumer=_consumer())
        self.assertEqual(bad["lanes"]["spot"]["max_ms"], 500.0)  # display rounding
        self.assertIn("primary_spot_max", bad["violations"])

    def test_budget_cannot_be_relaxed_above_500ms(self):
        report = self._audit((10, 10, 500_000_001)).qualify(
            self.targets, 1000, projection=_projection(), consumer=_consumer())
        self.assertEqual(report["budget_ns"], 500_000_000)
        self.assertIn("primary_options_max", report["violations"])

    def test_missing_duplicate_invalid_and_unexpected_lane_fail_closed(self):
        audit = PrimaryLiveLatencyAudit()
        audit.record_completion(_row("index", received=None), completed_ns=10)
        audit.record_completion(_row("future"), completed_ns=10)
        audit.record_completion(_row("future"), completed_ns=11)
        audit.record_completion(_row("option"), completed_ns=10)
        report = audit.qualify(self.targets, 500, projection=_projection(), consumer=_consumer())
        self.assertEqual(set(report["violations"]), {"primary_spot_coverage", "primary_futures_coverage"})
        self.assertEqual(report["lanes"]["spot"]["invalid_clock_count"], 1)
        smaller = audit.qualify({"spot": 1, "futures": 1}, 500,
                                projection=_projection(2), consumer=_consumer(2))
        self.assertIn("primary_unexpected_lane", smaller["violations"])

    def test_missing_or_late_primary_worker_evidence_cannot_pass(self):
        audit = self._audit()
        for projection, consumer in (
            ({}, _consumer()), (_projection(2), _consumer()),
            (_projection(max_ns=500_000_001), _consumer()),
        ):
            self.assertIn("primary_projection", audit.qualify(
                self.targets, 500, projection=projection, consumer=consumer)["violations"])
        for consumer in ({}, _consumer(2), _consumer(max_ns=500_000_001),
                         {**_consumer(), "live_receive_to_callback_clock_unavailable": 1},
                         {**_consumer(), "primary_live": False}):
            self.assertIn("primary_consumer", audit.qualify(
                self.targets, 500, projection=_projection(), consumer=consumer)["violations"])

    def test_slow_durability_is_diagnostic_only_in_isolated_primary_profile(self):
        lanes = {lane: {"status": "RUNNING", "p99_ms": 800, "max_ms": 1500}
                 for lane in self.targets}
        primary = self._audit().qualify(self.targets, 500, projection=_projection(), consumer=_consumer())
        self.assertEqual(gate_paced_delivery(lanes, 500, independent_primary=True,
                                             primary_audit=primary), [])
        self.assertEqual(set(gate_paced_delivery(lanes, 500, independent_primary=False)),
                         set(self.targets))  # legacy gate unchanged
        self.assertIn("primary_evidence_missing", gate_paced_delivery(
            lanes, 500, independent_primary=True))
        lanes["spot"]["status"] = "DEGRADED_HANDLER"
        self.assertIn("spot", gate_paced_delivery(lanes, 500, independent_primary=True,
                                                 primary_audit=primary))


    def test_all_isolated_recorder_profiles_require_actual_primary_and_durable_receipts(self):
        # This is the synchronous recorder-process/external-reader regression:
        # durable publication can be slow while the independent live path
        # remains healthy. It must not be mistaken for primary latency.
        lanes = {lane: {"status": "RUNNING", "p99_ms": 509.749, "max_ms": 774.179}
                 for lane in self.targets}
        primary = self._audit().qualify(self.targets, 500, projection=_projection(), consumer=_consumer())
        receipts = {"ipc_acked": 3, "ipc_ack_timeouts": 0, "ipc_uncertain": 0, "ipc_rejected": 0}
        self.assertTrue(requires_independent_primary(recorder_process=True))
        self.assertFalse(requires_independent_primary(recorder_process=False))
        def gate(audit=primary, recorder=receipts, isolated=True):
            return gate_profile_delivery(lanes, 500, recorder_process=isolated,
                                         primary_audit=audit, recorder=recorder, expected=3)
        self.assertEqual(gate(), [])
        self.assertEqual(set(gate(isolated=False)), set(self.targets))
        self.assertIn("primary_evidence_missing", gate(audit=None))
        late = self._audit((10, 10, 500_000_001)).qualify(
            self.targets, 500, projection=_projection(), consumer=_consumer())
        self.assertIn("primary_options_max", gate(audit=late))
        for key, invalid in (("ipc_acked", 2), ("ipc_ack_timeouts", 1),
                             ("ipc_uncertain", 1), ("ipc_rejected", 1),
                             ("ipc_ack_timeouts", False)):
            with self.subTest(key=key, invalid=invalid):
                self.assertIn(key, gate(recorder={**receipts, key: invalid}))
        for key in receipts:
            incomplete = dict(receipts); incomplete.pop(key)
            self.assertIn(key, gate(recorder=incomplete))
        lanes["options"]["status"] = "DEGRADED_HANDLER"
        self.assertIn("options", gate())
