"""Offline epoch report tests; never use live services or certify observations."""
import copy
import importlib.util
import json
from pathlib import Path
import unittest

SCRIPT = Path(__file__).resolve().parents[2] / "deploy" / "market-integrity-epoch-report.py"
SPEC = importlib.util.spec_from_file_location("market_integrity_epoch_report", SCRIPT)
epoch = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(epoch)


def artifact(series, schema=2):
    identity = {"checkout_sha": "a" * 40, "deployed_sha": "a" * 40, "main_pid": 1,
                "start_monotonic_us": 900, "restarts": 0, "host_id_sha256": "b" * 64,
                "boot_id_sha256": "c" * 64}
    rows = []
    for i, entry in enumerate(series):
        if entry is None:
            rows.append({"wall_start_ms": i * 15_000, "error": "STATUS_FETCH_FAILED", "snapshot": None})
            continue
        roster, n = entry
        chains = {
            stream: {"roster_sha256": roster * 64, "expiry": "2026-12-08",
                     "option_feed": {"expected_contracts": count, "fresh_contracts": count},
                     "broker_iv": {"expected_contracts": count, "fresh_contracts": count},
                     "consumer": {"counters": dict.fromkeys(epoch.COUNTERS["consumer"], n)},
                     "sampler": {"counters": dict.fromkeys(epoch.COUNTERS["sampler"], n),
                                 "gauges": {"sample_count": count}}}
            for stream, count in epoch.STREAMS.items()
        }
        rows.append({"wall_start_ms": i * 15_000, "error": None, "snapshot": {"chains": chains}})
    return {"schema_version": schema, "collector_sha256": "d" * 64,
            "evidence_kind": "market_hours_integrity_observation", "phase": "baseline",
            "expected_sha": "a" * 40, "identity_start": identity, "identity_end": copy.deepcopy(identity),
            "interval_seconds": 15, "samples": rows,
            "summary": {"observation_complete": False, "production_certified": False}}


def run(doc):
    return epoch.analyze(json.dumps(doc).encode())


class EpochReportTests(unittest.TestCase):
    def test_regular_roster_and_return_to_old_roster(self):
        doc = artifact([("e", 100), ("e", 105), ("f", 0), ("f", 8), ("e", 1), ("e", 7)])
        report = run(doc)
        n = report["streams"]["NIFTY_WEEKLY"]
        self.assertEqual(n["adjacent_delta_lower_bounds"]["sampler.deadline_misses"], 19)
        self.assertEqual(n["adjacent_delta_lower_bounds"]["consumer.projection_checkpoint_batches"], 19)
        self.assertEqual(n["boundaries"]["roster_or_expiry_change"], 2)
        self.assertEqual(len(n["epochs"]), 3)
        self.assertFalse(report["source_observation_complete"])
        self.assertFalse(report["production_certified"])

    def test_counter_reset_without_roster_change(self):
        n = run(artifact([("e", 99), ("e", 2), ("e", 5)]))["streams"]["NIFTY_WEEKLY"]
        self.assertEqual(n["boundaries"]["counter_decrease"], 1)
        self.assertEqual(n["adjacent_delta_lower_bounds"]["sampler.deadline_misses"], 3)

    def test_missing_sample_splits_epoch(self):
        n = run(artifact([("e", 1), None, ("e", 99), ("e", 100)]))["streams"]["NIFTY_WEEKLY"]
        self.assertEqual(n["invalid_samples"], 1)
        self.assertEqual(n["boundaries"]["sample_gap"], 1)
        self.assertEqual(n["adjacent_delta_lower_bounds"]["sampler.deadline_misses"], 1)
        self.assertEqual(n["shared_full"], 3)
        self.assertEqual(n["sample_count"], 4)

    def test_timeline_gap_excludes_uncertain_interval(self):
        doc = artifact([("e", 5), ("e", 99), ("e", 100)])
        doc["samples"][1]["wall_start_ms"] = 45_000
        doc["samples"][2]["wall_start_ms"] = 60_000
        n = run(doc)["streams"]["NIFTY_WEEKLY"]
        self.assertEqual(n["boundaries"]["sample_gap"], 1)
        self.assertEqual(n["adjacent_delta_lower_bounds"]["sampler.deadline_misses"], 1)

    def test_missing_metrics_and_boolean_counters_do_not_become_zero(self):
        doc = artifact([("e", 1), ("e", 2), ("e", 3)])
        chain = doc["samples"][1]["snapshot"]["chains"]["NIFTY_WEEKLY"]
        chain["sampler"]["counters"]["deadline_misses"] = True
        n = run(doc)["streams"]["NIFTY_WEEKLY"]
        self.assertEqual(n["invalid_samples"], 1)
        self.assertEqual(n["adjacent_delta_lower_bounds"]["sampler.deadline_misses"], 0)
        self.assertEqual(n["boundaries"]["sample_gap"], 1)

    def test_identity_change_rejected(self):
        doc = artifact([("e", 1)])
        doc["identity_end"]["main_pid"] = 2
        with self.assertRaisesRegex(ValueError, "UNVERIFIED_RUNTIME_IDENTITY"):
            run(doc)

    def test_supported_schemas_do_not_rewrite_original_verdict(self):
        for version in (1, 2, 3):
            doc = artifact([("e", 1)], schema=version)
            doc["summary"]["observation_complete"] = True
            report = run(doc)
            self.assertTrue(report["source_observation_complete"])
            self.assertFalse(report["production_certified"])
            self.assertEqual(report["source_schema_version"], version)
            self.assertNotIn("host_id_sha256", json.dumps(report))
        doc = artifact([("e", 1)])
        del doc["collector_sha256"]
        with self.assertRaisesRegex(ValueError, "MISSING_COLLECTOR_DIGEST"):
            run(doc)

    def test_timeline_regression_rejected(self):
        doc = artifact([("e", 1), ("e", 2)])
        doc["samples"][1]["wall_start_ms"] = 0
        with self.assertRaisesRegex(ValueError, "INVALID_TIMELINE"):
            run(doc)


if __name__ == "__main__":
    unittest.main()
