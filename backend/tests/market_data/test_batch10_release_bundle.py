"""Synthetic offline fault regressions only; never live or certified evidence."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "backend/scripts/validate_batch10_release_bundle.py"
SPEC = importlib.util.spec_from_file_location("release_bundle", SCRIPT)
bundle = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(bundle)
fixture = bundle.load_module("bundle_probe_fixture", ROOT / "backend/tests/test_market_hours_integrity_probe.py")
SHA = "a" * 40
IDENTITY = {"deployed_sha": SHA, "checkout_sha": SHA, "host_id_sha256": "b" * 64,
            "boot_id_sha256": "c" * 64, "kernel": "6.8.0-test", "main_pid": 1234,
            "start_monotonic_us": 1000000, "restarts": 0}


def performance_fixture(name, started, ended):
    # Deliberately synthetic tolerance and isolation fixture, not owner evidence.
    credentials = {f"{slot}_{kind}": value for slot in ("real", "effective", "saved", "filesystem")
                   for kind, value in (("uid", 991), ("gid", 992))}
    return {
        "phase": name, "commit_sha": SHA, "host_id": IDENTITY["host_id_sha256"],
        "kernel": IDENTITY["kernel"], "python": "3.12", "market_session": "2026-12-07/NSE_OPEN",
        "captured_at": started.isoformat(), "ended_at": ended.isoformat(),
        "duration_seconds": (ended - started).total_seconds(),
        "runtime_identity_start": deepcopy(IDENTITY), "runtime_identity_end": deepcopy(IDENTITY),
        "isolation": {
            "analytics_ingress_mode": "production_connected",
            "producer_identity": {"uid": 0, "gid": 0, "configured_uid": 0, "pid": IDENTITY["main_pid"],
                                  "cgroup": "/system.slice/algo-trading.service",
                                  "configured_cgroup": "/system.slice/algo-trading.service",
                                  "pid_in_configured_cgroup": True},
            "expected_uid": 991, "expected_gid": 992, "service_identity": credentials,
            "worker_identity": credentials, "worker_cgroup_populated": True,
            "service_cgroup": "/system.slice/algo-analytics.service",
            "worker_cgroup": "/system.slice/algo-analytics.service/worker",
            "market_data_cgroup": "/system.slice/algo-trading.service",
            "worker_cgroup_is_dedicated_leaf": True, "worker_cgroup_child_count": 0,
            "worker_cgroup_process_count": 1, "cpu_controller_enabled": True, "memory_controller_enabled": True,
            "market_data_pid_in_worker_cgroup": False, "worker_cpu_quota_usec": 50000,
            "worker_cpu_period_usec": 100000, "worker_memory_max_bytes": 1024,
            "has_broker_credentials": False, "has_database_credentials": False,
            "has_redis_credentials": False, "has_order_routing_credentials": False,
        },
        "metrics": {
            "host": {"cpu_percent": 30, "memory_available_bytes": 1000000,
                     "swap_in_bytes": 0, "disk_read_bytes": 1, "disk_write_bytes": 1},
            "feed": {"ticks_received": 60, "normalized_records_emitted": 900,
                     "normalized_records_delivered": 900, "socket_reconnects": 0,
                     "socket_states": {g: "CONNECTED" for g in bundle.probe.GROUPS}},
            "callback": {"slow_count": 0, "queue_depth_max": 1, "duration_ms": {"samples": [1, 2, 3, 4]}},
            "admission": {"rejected": 0, "latency_ms": {"samples": [1, 2, 3]}},
            "scanner": {"desired_state": "ON", "runner_ready": True, "nifty_spot_fresh": True,
                        "banknifty_spot_fresh": True, "option_quote_fresh": 44, "option_quote_total": 48},
            "evaluation": {"sample_interval_seconds": {"samples": [1, 1, 1]},
                           "interval_seconds": {"samples": [60, 60, 60]}},
            "broker_iv": {"latency_ms": {"samples": [10, 11]}},
            "database": {"queue_latency_ms": {"samples": [1, 2]}},
            "notification": {"queue_latency_ms": {"samples": [1, 2]}},
            "analytics": {"cpu_usage_usec": 100, "memory_peak_bytes": 1000, "memory_events_oom": 0,
                          "jobs_accepted": 10, "jobs_success": 10, "jobs_failed": 0,
                          "jobs_unknown": 0, "jobs_outstanding": 0},
        },
    }


def policy_fixture():
    return {
        "max_callback_p99_regression_pct": 20, "min_feed_delivery_ratio": 0.99,
        "max_iv_sample_interval_regression_pct": 20, "max_iv_evaluation_interval_regression_pct": 20,
        "max_broker_iv_latency_p99_regression_pct": 20, "max_database_queue_latency_p99_regression_pct": 20,
        "max_notification_queue_latency_p99_regression_pct": 20, "worker_memory_limit_bytes": 1024,
        "max_host_cpu_percent": 80, "min_host_memory_available_bytes": 500000,
        "max_swap_increase_bytes_per_15m": 0, "max_disk_read_bytes_per_15m": 100,
        "max_disk_write_bytes_per_15m": 100, "min_feed_tick_rate_ratio": 0.8,
        "max_socket_reconnects_per_15m": 1, "max_callback_slow_count_per_15m": 1,
        "max_callback_queue_depth": 10, "max_admission_rejections_per_15m": 0,
        "max_admission_latency_p99_regression_pct": 20, "max_analytics_cpu_percent": 50,
        "min_option_quote_coverage_ratio": 0.9, "min_option_quote_fresh_count_retention_ratio": 0.9,
    }


class ReleaseBundleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.documents = {}
        for phase_index, name in enumerate(bundle.PHASES):
            index = phase_index * 61
            rows = []
            for i in range(61):
                row = fixture.sample(index + i)
                row["offset_seconds"] = i * 15
                rows.append(row)
            started = datetime.fromtimestamp(rows[0]["wall_start_ms"] / 1000, timezone.utc)
            ended = started + timedelta(seconds=900.02)
            market = {
                "schema_version": bundle.probe.SCHEMA_VERSION,
                "evidence_kind": "market_hours_integrity_observation",
                "phase": name, "expected_sha": SHA, "collector_sha256": bundle.probe.collector_sha256(),
                "identity_start": deepcopy(IDENTITY), "identity_end": deepcopy(IDENTITY),
                "started_at": started.isoformat(), "ended_at": ended.isoformat(),
                "duration_seconds": 900.02, "requested_duration_seconds": 900, "interval_seconds": 15,
                "samples": rows,
                "summary": bundle.probe.summarize(rows, duration=900, interval=15,
                                                  identity_start=IDENTITY, identity_end=IDENTITY),
            }
            assert market["summary"]["observation_complete"], market["summary"]["failed_checks"]
            cls.documents[name] = (market, performance_fixture(name, started, ended))

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.manifest_path = self.root / "manifest.json"
        self.policy_path = self.root / "policy.json"
        self.policy_path.write_text(json.dumps(policy_fixture()), encoding="utf-8")
        self.policy_hash = hashlib.sha256(self.policy_path.read_bytes()).hexdigest()
        self.docs = deepcopy(self.documents)
        self.manifest = {
            "schema_version": 1, "release_bundle_version": 1,
            "evidence_kind": "captured_vps_raw_evidence",
            "collector": {"name": "test-only", "version": "1", "command": "fixture",
                          "config_sha256": "d" * 64},
            "approved_policy_sha256": self.policy_hash, "phases": {},
        }
        for name, (market, perf) in self.docs.items():
            self.manifest["phases"][name] = {
                **{k: perf[k] for k in bundle.raw_validator.IDENTITY},
                "started_at": market["started_at"], "ended_at": market["ended_at"],
                "runtime_identity_start": deepcopy(IDENTITY), "runtime_identity_end": deepcopy(IDENTITY),
                "market_observation_path": name + "-market.json",
                "performance_observation_path": name + "-performance.json",
                "raw_artifacts": [],
                "metrics": [{"name": metric_name, "sampling_interval_seconds": 15,
                             "sample_count": len(market["samples"]), "samples": [
                                 {"timestamp": datetime.fromtimestamp(row["wall_start_ms"] / 1000, timezone.utc).isoformat(),
                                  "value": row["snapshot"]["feed"][field]}
                                 for row in market["samples"]]}
                            for metric_name, field in bundle.COLLECTOR_METRICS.items()],
            }

    def save(self):
        for name, (market, perf) in self.docs.items():
            phase = self.manifest["phases"][name]
            phase["raw_artifacts"] = []
            for kind, doc in (("market", market), ("performance", perf)):
                rel = f"{name}-{kind}.json"
                raw = json.dumps(doc).encode()
                (self.root / rel).write_bytes(raw)
                phase["raw_artifacts"].append({"path": rel, "sha256": hashlib.sha256(raw).hexdigest(),
                                              "size_bytes": len(raw)})
        self.manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")

    def run_bundle(self, **kwargs):
        return bundle.validate_bundle(self.manifest_path, self.root, self.policy_path,
                                      kwargs.get("sha", SHA), kwargs.get("policy_hash", self.policy_hash))

    def reject(self, message):
        self.save()
        with self.assertRaisesRegex(ValueError, message):
            self.run_bundle()

    def test_complete_bound_bundle_never_certifies(self):
        self.save()
        report = self.run_bundle()
        self.assertTrue(report["passed"])
        self.assertFalse(report["production_certified"])
        self.assertFalse(report["production_latency_certified"])
        self.assertFalse(report["owner_approval_authenticity_verified"])
        self.assertFalse(report["metric_sample_values_recomputed_from_raw"])
        self.assertEqual(report["runtime_identity"], IDENTITY)
        self.assertEqual(set(report["phase_bindings"]), set(bundle.PHASES))
        self.assertEqual(set(report["phase_boundary_integrity"]), {"baseline_to_pressure", "pressure_to_recovery"})
        self.assertTrue(all(item["passed"] for item in report["phase_boundary_integrity"].values()))
        for item in report["collector_metric_bindings"].values():
            self.assertEqual(item["sample_count_per_series"], 61)
            self.assertEqual(item["raw_series_count"], 3)
            self.assertEqual(item["tick_delta"], 60)
            self.assertEqual(item["option_quote_fresh_min"], 44)
            self.assertTrue(item["passed"])

    def test_unapproved_policy_even_when_manifest_is_rehashed(self):
        self.policy_path.write_text(json.dumps({**policy_fixture(), "max_host_cpu_percent": 100}))
        self.manifest["approved_policy_sha256"] = hashlib.sha256(self.policy_path.read_bytes()).hexdigest()
        self.reject("independently supplied digest")

    def test_wrong_release(self):
        self.save()
        with self.assertRaisesRegex(ValueError, "revision/phase mismatch"):
            self.run_bundle(sha="e" * 40)

    def test_rehashed_market_from_different_pid(self):
        market = self.docs["pressure"][0]
        for key in ("identity_start", "identity_end"):
            market[key]["main_pid"] += 1
        self.reject("cross-phase runtime identity mismatch")

    def test_rehashed_same_pid_different_boot(self):
        market = self.docs["recovery"][0]
        for key in ("identity_start", "identity_end"):
            market[key]["boot_id_sha256"] = "e" * 64
        self.reject("cross-phase runtime identity mismatch")

    def test_raw_phase_different_start_epoch(self):
        self.manifest["phases"]["pressure"]["runtime_identity_end"]["start_monotonic_us"] += 1
        self.reject("raw end runtime identity mismatch")

    def test_performance_phase_different_producer(self):
        self.docs["pressure"][1]["isolation"]["producer_identity"]["pid"] += 1
        self.reject("producer PID differs")

    def test_performance_phase_different_host(self):
        self.docs["pressure"][1]["host_id"] = "e" * 64
        self.reject("performance release/host/session identity mismatch")

    def test_performance_phase_different_window(self):
        perf = self.docs["pressure"][1]
        for key in ("captured_at", "ended_at"):
            perf[key] = (datetime.fromisoformat(perf[key]) + timedelta(seconds=1)).isoformat()
        self.reject("performance/market phase window mismatch")

    def test_raw_window_different_from_market(self):
        phase = self.manifest["phases"]["baseline"]
        phase["started_at"] = (datetime.fromisoformat(phase["started_at"]) - timedelta(seconds=1)).isoformat()
        self.reject("raw/market phase window mismatch")

    def test_different_session(self):
        self.docs["pressure"][1]["market_session"] = "2026-12-08/NSE_OPEN"
        self.reject("performance release/host/session identity mismatch")

    def test_reused_path_cannot_stand_in_for_another_artifact(self):
        self.manifest["phases"]["pressure"]["performance_observation_path"] = "baseline-performance.json"
        self.reject("not uniquely bound")

    def test_tampered_bytes_rejected_even_if_same_length(self):
        self.save()
        path = self.root / "pressure-performance.json"
        path.write_bytes(path.read_bytes().replace(b'"cpu_percent": 30', b'"cpu_percent": 31'))
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            self.run_bundle()

    def test_missing_market_check_cannot_be_silently_removed(self):
        market = self.docs["pressure"][0]
        del market["samples"][15]["snapshot"]["checks"]["orders_off"]
        market["summary"] = bundle.probe.summarize(market["samples"], duration=900, interval=15,
                                                   identity_start=IDENTITY, identity_end=IDENTITY)
        self.reject("missing/malformed collector check inventory")

    def test_missing_counter_in_all_samples_is_not_clean_evidence(self):
        market = self.docs["pressure"][0]
        for row in market["samples"]:
            del row["snapshot"]["feed"]["normalized_delivery_errors"]
        # A hash and a recomputed summary do not excuse an incomplete shape.
        self.reject("missing/malformed collector snapshot inventory")

    def test_boolean_counter_rejected(self):
        self.docs["pressure"][0]["samples"][0]["snapshot"]["feed"]["normalized_delivery_errors"] = False
        self.reject("malformed collector counter")

    def test_market_observation_overlong_rejected(self):
        self.docs["pressure"][0]["duration_seconds"] = 1000
        self.reject("market duration exceeds")

    def test_false_orders_off_check_preserves_failed_observation(self):
        market = self.docs["pressure"][0]
        market["samples"][15]["snapshot"]["checks"]["orders_off"] = False
        market["summary"] = bundle.probe.summarize(market["samples"], duration=900, interval=15,
                                                   identity_start=IDENTITY, identity_end=IDENTITY)
        self.save()
        report = self.run_bundle()
        self.assertFalse(report["passed"])
        self.assertFalse(report["market_integrity"]["observation_complete"])

    def test_integral_but_out_of_tolerance_bundle_fails(self):
        self.docs["pressure"][1]["metrics"]["host"]["cpu_percent"] = 90
        self.save()
        report = self.run_bundle()
        self.assertFalse(report["passed"])
        self.assertTrue(report["market_integrity"]["observation_complete"])
        self.assertFalse(report["approved_tolerance_comparison"]["passed"])

    def test_invalid_option_scope(self):
        self.docs["recovery"][1]["metrics"]["scanner"]["option_quote_total"] = 49
        self.reject("option scope differs")

    def test_boolean_identity_rejected(self):
        self.docs["pressure"][1]["runtime_identity_start"]["restarts"] = False
        self.reject("performance start runtime identity mismatch")

    def test_different_sampling_cadence_rejected(self):
        self.docs["pressure"][0]["interval_seconds"] = 10
        self.reject("locked 900s/15s")

    def test_duplicate_json_keys_rejected(self):
        self.save()
        phase = self.manifest["phases"]["recovery"]
        path = self.root / phase["performance_observation_path"]
        raw = path.read_bytes().replace(b'{"phase":', b'{"phase": "baseline", "phase":', 1)
        path.write_bytes(raw)
        phase["raw_artifacts"][1].update(size_bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
        self.manifest_path.write_text(json.dumps(self.manifest))
        with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
            self.run_bundle()

    def recompute_market_summary(self, name):
        market = self.docs[name][0]
        market["summary"] = bundle.probe.summarize(
            market["samples"], duration=900, interval=15,
            identity_start=IDENTITY, identity_end=IDENTITY)
        return market["summary"]

    def test_forged_raw_collector_value_rejected_even_with_correct_artifact_hashes(self):
        self.manifest["phases"]["pressure"]["metrics"][0]["samples"][15]["value"] += 1
        self.reject("collector metric value/time mismatch")

    def test_shifted_raw_collector_timestamp_rejected_even_inside_phase(self):
        sample = self.manifest["phases"]["pressure"]["metrics"][0]["samples"][15]
        sample["timestamp"] = (datetime.fromisoformat(sample["timestamp"]) + timedelta(milliseconds=1)).isoformat()
        self.reject("collector metric value/time mismatch")

    def test_missing_canonical_series_not_replaced_by_arbitrary_metric(self):
        for phase in self.manifest["phases"].values():
            phase["metrics"][1]["name"] = "unrelated.metric"
        self.reject("missing locked collector metric feed.option_fresh")

    def test_arbitrary_tick_aggregate_cannot_pass_tolerance(self):
        self.docs["pressure"][1]["metrics"]["feed"]["ticks_received"] = 6000
        self.reject("performance tick delta differs from collector")

    def test_optimistic_freshness_aggregate_cannot_ignore_observed_minimum(self):
        self.docs["pressure"][1]["metrics"]["scanner"]["option_quote_fresh"] = 48
        self.reject("performance option coverage differs from collector minimum")

    def test_gauge_non_numeric_rejected_even_with_green_checks(self):
        self.docs["pressure"][0]["samples"][15]["snapshot"]["journal"]["gauges"]["append_queue_depth"] = True
        self.reject("malformed collector gauge")

    def test_nonfinite_exponent_json_rejected(self):
        with self.assertRaisesRegex(ValueError, "non-finite JSON number"):
            bundle.parse_json(b'{"x":1e999}')

    def test_wall_and_monotonic_duration_must_agree(self):
        self.docs["baseline"][0]["duration_seconds"] = 910
        self.reject("wall/monotonic duration mismatch")

    def test_counter_reset_hidden_between_individually_green_phases(self):
        for row in self.docs["baseline"][0]["samples"]:
            row["snapshot"]["feed"]["normalized_delivery_errors"] = 5
        self.assertTrue(self.recompute_market_summary("baseline")["observation_complete"])
        self.save()
        report = self.run_bundle()
        self.assertTrue(report["market_integrity"]["observation_complete"])
        self.assertFalse(report["passed"])
        edge = report["phase_boundary_integrity"]["baseline_to_pressure"]
        self.assertFalse(edge["passed"])
        self.assertIn("feed.normalized_delivery_errors", edge["counter_resets"])

    def test_integrity_errors_hidden_in_phase_transition(self):
        for name in ("pressure", "recovery"):
            for row in self.docs[name][0]["samples"]:
                row["snapshot"]["feed"]["normalized_delivery_errors"] = 1
            self.assertTrue(self.recompute_market_summary(name)["observation_complete"])
        self.save()
        report = self.run_bundle()
        self.assertTrue(report["market_integrity"]["observation_complete"])
        self.assertFalse(report["passed"])
        edge = report["phase_boundary_integrity"]["baseline_to_pressure"]
        self.assertEqual(edge["integrity_counter_increases"]["feed.normalized_delivery_errors"], 1)

    def test_generation_changed_only_between_phases(self):
        for name in ("pressure", "recovery"):
            for row in self.docs[name][0]["samples"]:
                row["snapshot"]["lanes"]["options"]["gauges"]["lane_generation"] += 1
            self.assertTrue(self.recompute_market_summary(name)["observation_complete"])
        self.save()
        report = self.run_bundle()
        self.assertTrue(report["market_integrity"]["observation_complete"])
        self.assertFalse(report["passed"])
        self.assertIn("lane.options.lane_generation",
                      report["phase_boundary_integrity"]["baseline_to_pressure"]["generation_changes"])

    def test_missing_boundary_is_not_zero_loss(self):
        previous = {"name": "baseline", "ended": datetime(2026, 12, 7, 5, tzinfo=timezone.utc),
                    "rows": [{"error": "NETWORK_ERROR"}]}
        current = {"name": "pressure", "started": datetime(2026, 12, 7, 5, tzinfo=timezone.utc),
                   "rows": [self.docs["pressure"][0]["samples"][0]]}
        result = bundle.compare_phase_boundary(previous, current, IDENTITY)
        self.assertFalse(result["passed"])
        self.assertEqual(result["reason"], "MISSING_BOUNDARY_SAMPLE")

    def test_offline_metric_export_is_exact_and_does_not_certify(self):
        self.save()
        path = self.root / "baseline-market.json"
        result = subprocess.run([sys.executable, str(SCRIPT), "--extract-collector-metrics", str(path)],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["classification"], "COLLECTOR_METRIC_EXPORT")
        self.assertFalse(report["production_certified"])
        self.assertEqual(report["market_observation_sha256"], hashlib.sha256(path.read_bytes()).hexdigest())
        self.assertEqual(report["metrics"], self.manifest["phases"]["baseline"]["metrics"])

    def test_first_wall_timestamp_floor_anchors_to_exact_phase_start(self):
        market = self.docs["baseline"][0]
        market["started_at"] = (datetime.fromisoformat(market["started_at"])
                                + timedelta(microseconds=500)).isoformat()
        exported = bundle.extract_collector_metrics(market, "baseline")
        self.assertEqual(exported[0]["samples"][0]["timestamp"], market["started_at"])
        market["started_at"] = (datetime.fromisoformat(market["started_at"])
                                + timedelta(milliseconds=2)).isoformat()
        with self.assertRaisesRegex(ValueError, "timestamp before phase"):
            bundle.extract_collector_metrics(market, "baseline")

    def test_export_does_not_fill_failed_requests(self):
        market = self.docs["baseline"][0]
        market["samples"][1]["error"] = "NETWORK_ERROR"
        market["samples"][1]["snapshot"] = None
        exported = bundle.extract_collector_metrics(market, "baseline")
        self.assertTrue(all(metric["sample_count"] == 60 for metric in exported))
        self.assertTrue(all(metric["samples"][1]["value"] == market["samples"][2]["snapshot"]["feed"][field]
                            for metric, field in zip(exported, bundle.COLLECTOR_METRICS.values())))

    def test_export_rejects_wrong_collector_revision(self):
        market = self.docs["baseline"][0]
        market["collector_sha256"] = "e" * 64
        with self.assertRaisesRegex(ValueError, "collector revision/phase/cadence mismatch"):
            bundle.extract_collector_metrics(market, "baseline")

    def test_cli_returns_failure_for_failed_observation(self):
        self.docs["pressure"][1]["metrics"]["host"]["cpu_percent"] = 90
        self.save()
        command = [sys.executable, str(SCRIPT), "--manifest", str(self.manifest_path),
                   "--evidence-root", str(self.root), "--approved-policy", str(self.policy_path),
                   "--expected-sha", SHA, "--expected-policy-sha256", self.policy_hash]
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertFalse(json.loads(result.stdout)["passed"])


if __name__ == "__main__":
    unittest.main()
