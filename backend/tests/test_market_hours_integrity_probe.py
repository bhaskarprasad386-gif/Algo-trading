"""Read-only evidence capture regressions using synthetic status payloads."""
import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[2] / "deploy" / "market-hours-integrity-probe.py"
SPEC = importlib.util.spec_from_file_location("market_hours_integrity_probe", SCRIPT)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)
SHA = "a" * 40
from datetime import datetime, timezone
START_MS = int(datetime(2026, 12, 7, 4, 30, tzinfo=timezone.utc).timestamp() * 1000)


def payload(index=0):
    stamp = START_MS + index * 15_000
    chains = {}
    broker_chains = {}
    for stream, expected in probe.STREAMS.items():
        consumer = {
            "status": "RUNNING", "phase": "WAITING_FOR_COMMIT",
            "checkpoint_mode": "DURABLE_PROJECTION", "registered": True,
            "worker_alive": True, "durable_replay": True,
            **{k: index * 100 if k in ("processed", "filtered", "projection_checkpoint_batches") else 0 for k in probe.CONSUMER_COUNTERS},
            **{k: 20 for k in probe.CONSUMER_GAUGES},
            "projection_scan_pages": 4, "projection_record_limit": 1536, "last_projection_replay_pages": 4,
            "checkpoint_sequence": 1000 + index,
            "latest_local_committed_sequence": 1000 + index,
            "last_error": "sensitive-error-text",
        }
        symbol, expiry_type = stream.split("_", 1)
        expiry = "2026-12-08" if expiry_type == "WEEKLY" else "2026-12-29"
        chains[stream] = {
            "enabled": True, "universe_tokens": expected, "symbol": symbol, "expiry_type": expiry_type,
            "expiry_selection": {"selected_expiry": expiry},
            "option_feed": {
                "status": "LIVE", "expiry": expiry, "underlying": symbol, "owns_subscriptions": False,
                "tokens": [f"sensitive-token-{stream}-{x}" for x in range(expected)],
                "quotes": [{"token": "raw-secret", "ltp": 123.45}],
                "expected_contracts": expected, "fresh_contracts": expected - 2,
                "available_contracts": expected, "missing_contracts": 2,
                "two_sided_quote_contracts": expected - 3,
                "durable_consumer": consumer,
            },
            "sampler": {
                "status": "LIVE", "cadence_seconds": 1, "history_persistence": "ENABLED",
                "history_persistence_error": None,
                **{k: index * 10 if k == "history_persisted_count" else 0 for k in probe.SAMPLER_COUNTERS},
                **{k: 3 for k in probe.SAMPLER_GAUGES},
                "sampled_at_ns": stamp * 1_000_000,
                "sample_timing": {"last_duration_ms": 5.0, "max_duration_ms": 15.0, "deadline_misses": index},
                "raw_live_metrics": [{"token": "raw-secret", "iv": 22}],
            },
        }
        broker_chains[stream] = {
            "status": "LIVE", "source": "ANGEL_ONE", "expected_contracts": expected, "underlying": symbol, "expiry": expiry,
            "fresh_contracts": expected, "available_contracts": expected, "missing_contracts": 0,
            "captured_at_ns": stamp * 1_000_000, "last_success_at_ns": stamp * 1_000_000,
            "consecutive_failures": 0,
        }
    lanes = {
        lane: {"status": "RUNNING", **{k: index * 100 if k in ("accepted", "processed", "worker_service_completed", "provider_sequence_exact_duplicate_rejected") else 0 for k in probe.LANE_COUNTERS},
               **{k: 2 for k in probe.LANE_GAUGES}, "queue_capacity": 2048}
        for lane in probe.LANES
    }
    callbacks = {
        group: {"running": True, "closed": False, "integrity_fault": False,
                "delivery_status": "HEALTHY",
                **{k: index * 100 if k in ("accepted_batches", "processed_batches") else 0 for k in probe.CALLBACK_COUNTERS},
                **{k: 2 for k in probe.CALLBACK_GAUGES}, "queue_capacity": 2048}
        for group in probe.GROUPS
    }
    return {
        "status": "ok", "desired_state": "ON", "orders_enabled": False, "market_open": True,
        "sampled_at_ms": stamp, "shared_runner_ready": True, "shared_runner_connected": True,
        "shared_runner": {
            "enabled": True, "initial_option_bootstrap_done": True,
            "lifecycle": {"spot_instruments": 2, "futures_instruments": 2, "options_instruments": 48,
                          "shared_websocket": {"active_instruments": 52, "required_socket_groups": sorted(probe.GROUPS),
                                               "connected_groups": sorted(probe.GROUPS),
                                               **{k: 1000 + index if k == "ticks_received" else 0 for k in probe.FEED_COUNTERS},
                                               "callback_dispatch_by_group": callbacks}},
            "state": {k: index * 10 if k in ("accepted_ticks", "durable_admitted_ticks") else 0 for k in probe.STATE_COUNTERS},
            "feed_health_by_group": {name: {"count": 1, "fresh_count": 1, "ce_fresh_count": 0, "pe_fresh_count": 0, "max_age_seconds": 0.1} for name in probe.FEED_GROUPS},
            "option_quote_coverage": {"fresh": 44, "total": 48},
            "readiness": {"core_market_data_fresh": True, "subscription_universe_complete": True},
            "event_transport": {"lanes": lanes},
            "observation_journal": {"enabled": True,
                "recorder": {"running": True, "failed": False,
                             **{k: index * 10 if k in ("spool_appended", "sqlite_committed", "append_ack_count", "checkpoint_writes", "replay_frames_read", "replay_pages_read") else 0 for k in probe.RECORDER_COUNTERS},
                             **{k: 2 for k in probe.RECORDER_GAUGES}},
                "admission": {"outstanding_depth": 2},
                "commit_notifications": {"local_committed_sequence": 1000 + index}},
        },
        "runtime": {"orders_enabled": False, "enabled_streams": list(probe.STREAMS),
            "market_data_connection": {"isolation": "SHARED_INDEX_MARKET_DATA_RUNNER",
                                       "iv_owns_subscriptions": False, "iv_owns_shared_runner": False},
            "health": {"status": "RUNNING", "worker_alive": True, "last_refresh_age_ms": 20,
                       "last_refresh_cycle_duration_ms": 10, "active_refresh_cycle_age_ms": None,
                       "last_refresh_cycle_failed": False},
            "broker_iv": {"source": "ANGEL_ONE_OPTION_GREEKS", "rest_calls_from_websocket_callback": 0,
                          "chains": broker_chains},
            "option_chains": chains,
            "unrelated": {"access_token": "secret-credential"},
        },
    }


def sample(index, data=None):
    stamp = START_MS + index * 15_000
    return {"offset_seconds": index * 15, "wall_start_ms": stamp, "wall_end_ms": stamp + 10,
            "error": None, "snapshot": probe.extract(payload(index) if data is None else data)}


def summary(rows, end=None):
    identity = {"deployed_sha": SHA, "main_pid": 3}
    return probe.summarize(rows, duration=900, interval=15, identity_start=identity,
                           identity_end=identity if end is None else end)


def isolated_payload(index=0):
    data = payload(index)
    recorder = data["shared_runner"]["observation_journal"]["recorder"]
    recorder.update({
        "process_isolated": True,
        **{key: 0 for key in probe.IPC_COUNTERS + probe.IPC_GAUGES},
        "process_generation": 1, "ipc_capacity": 4096,
        "ipc_worker_alive": True, "ipc_deadline_watchdog_alive": True,
        "status_age_seconds": 0.1, "ipc_last_reply_age_seconds": 0.01,
        "error": "secret-ipc-error",
    })
    return data


class IntegrityProbeTests(unittest.TestCase):
    def test_isolated_recorder_ipc_allowlist_and_fail_closed(self):
        embedded = probe.extract(payload())
        self.assertNotIn("ipc", embedded["journal"])
        self.assertNotIn("isolated_recorder_ipc", embedded["checks"])
        data = isolated_payload()
        evidence = probe.extract(data)
        self.assertTrue(all(evidence["checks"].values()), evidence["checks"])
        self.assertEqual(evidence["journal"]["ipc"]["gauges"]["status_age_seconds"], 0.1)
        self.assertEqual(evidence["journal"]["ipc"]["gauges"]["ipc_last_reply_age_seconds"], 0.01)
        self.assertNotIn("secret-ipc-error", json.dumps(evidence))
        recorder = data["shared_runner"]["observation_journal"]["recorder"]
        recorder["ipc_fault_notifications_in_flight"] = 1
        self.assertFalse(probe.extract(data)["checks"]["isolated_recorder_ipc"])
        recorder["ipc_fault_notifications_in_flight"] = 0
        del recorder["status_age_seconds"]
        self.assertFalse(probe.extract(data)["checks"]["isolated_recorder_ipc"])

    def test_ipc_watchdog_liveness_and_capacity_gate_observation(self):
        data = isolated_payload()
        recorder = data["shared_runner"]["observation_journal"]["recorder"]
        recorder["ipc_deadline_watchdog_alive"] = False
        self.assertFalse(probe.extract(data)["checks"]["isolated_recorder_ipc"])
        recorder["ipc_deadline_watchdog_alive"] = True
        recorder["ipc_pending"] = recorder["ipc_capacity"]
        recorder["ipc_in_flight"] = 1
        self.assertFalse(probe.extract(data)["checks"]["isolated_recorder_ipc"])
        recorder["ipc_pending"] -= 1
        self.assertTrue(probe.extract(data)["checks"]["isolated_recorder_ipc"])

    def test_ipc_fault_delta_and_generation_change_gate_observation(self):
        rows = [sample(i, isolated_payload(i)) for i in range(61)]
        self.assertTrue(summary(rows)["observation_complete"])
        ipc = rows[-1]["snapshot"]["journal"]["ipc"]
        ipc["counters"]["ipc_uncertain"] = 1
        ipc["gauges"]["process_generation"] = 2
        report = summary(rows)
        self.assertFalse(report["observation_complete"])
        self.assertEqual(report["integrity_counter_increases"]["journal.ipc.ipc_uncertain"], 1)
        self.assertEqual(report["generation_changes"]["journal.ipc.process_generation"], 1)

    def test_ipc_missing_samples_gate_observation(self):
        rows = [sample(i, isolated_payload(i)) for i in range(61)]
        rows[10] = sample(10)
        report = summary(rows)
        self.assertFalse(report["observation_complete"])
        self.assertIn("journal.ipc.ipc_uncertain", report["missing_counter_samples"])


    def test_actual_schema_and_allowlist(self):
        evidence = probe.extract(payload())
        self.assertTrue(all(evidence["checks"].values()), evidence["checks"])
        self.assertEqual(evidence["feed"]["option_total"], 48)
        self.assertEqual(evidence["chains"]["BANKNIFTY_MONTHLY"]["consumer"]["gauges"]["projection_record_limit"], 1536)
        encoded = json.dumps(evidence)
        for secret in ("sensitive-token", "raw-secret", "secret-credential", "sensitive-error-text", "123.45"):
            self.assertNotIn(secret, encoded)
        self.assertNotIn("quotes", evidence["chains"]["NIFTY_WEEKLY"]["option_feed"])

    def test_missing_malformed_and_old_projection_fields_fail_closed(self):
        data = payload()
        data["shared_runner"]["lifecycle"]["shared_websocket"]["active_instruments"] = True
        data["shared_runner"]["event_transport"]["lanes"]["options"]["oldest_queued_age_ns"] = float("nan")
        chain = data["runtime"]["option_chains"]["NIFTY_WEEKLY"]
        del chain["sampler"]["history_persistence_batch_size"]
        del chain["option_feed"]["durable_consumer"]["projection_record_limit"]
        chain["option_feed"]["tokens"][0] = chain["option_feed"]["tokens"][1]
        evidence = probe.extract(data)
        for key in ("universe", "lane_options", "NIFTY_WEEKLY_scope", "NIFTY_WEEKLY_sampler", "NIFTY_WEEKLY_projection"):
            self.assertFalse(evidence["checks"][key])
        json.dumps(evidence, allow_nan=False)

    def test_complete_15_minute_timeline_no_automatic_certification(self):
        rows = [sample(i) for i in range(61)]
        report = summary(rows)
        self.assertTrue(report["observation_complete"], report["failed_checks"])
        self.assertFalse(report["production_certified"])
        self.assertEqual(report["counter_deltas"]["feed.ticks_received"], 60)
        self.assertEqual(report["counter_deltas"]["NIFTY_WEEKLY.consumer.projection_checkpoint_batches"], 6000)
        self.assertEqual(report["sampled_gauge_min"]["feed.option_fresh"], 44)

    def test_timeline_missing_requests_duplicate_stamps_and_reset(self):
        rows = [sample(i) for i in range(61)]
        rows.pop(20)
        duplicate = copy.deepcopy(rows[4]["snapshot"])
        rows[5]["snapshot"] = duplicate
        rows[10]["snapshot"]["chains"]["NIFTY_WEEKLY"]["sampler"]["counters"]["history_persisted_count"] = 0
        report = summary(rows)
        self.assertFalse(report["observation_complete"])
        self.assertIn("INVALID_SERVER_TIMELINE", report["failed_checks"])
        self.assertIn("INCOMPLETE_TIMELINE", report["failed_checks"])
        self.assertIn("COUNTER_RESET", report["failed_checks"])
        self.assertIsNone(report["counter_deltas"]["NIFTY_WEEKLY.sampler.history_persisted_count"])

    def test_open_session_orders_off_exact_scope_identity_and_progress(self):
        rows = [sample(i) for i in range(61)]
        data = payload(10)
        data["market_open"] = False
        data["orders_enabled"] = True
        data["shared_runner"]["lifecycle"]["shared_websocket"]["connected_groups"] = ["3:0", "3:1", "3:1"]
        rows[10] = sample(10, data)
        for row in rows:
            row["snapshot"]["feed"]["ticks_received"] = 100
            row["snapshot"]["chains"]["BANKNIFTY_MONTHLY"]["consumer"]["counters"]["projection_checkpoint_batches"] = 1
        report = summary(rows, {"deployed_sha": SHA, "main_pid": 4})
        for key in ("market_open", "orders_off", "three_groups", "RUNTIME_IDENTITY_CHANGED",
                    "NO_FEED_PROGRESS", "BANKNIFTY_MONTHLY_NO_PROJECTION_PROGRESS"):
            self.assertIn(key, report["failed_checks"])

    def test_aggregate_progress_cannot_mask_individual_socket_or_lane_stall(self):
        rows = [sample(i) for i in range(61)]
        for row in rows:
            snap = row["snapshot"]
            snap["callbacks"]["3:1"]["counters"]["processed_batches"] = 0
            snap["lanes"]["futures"]["counters"]["accepted"] = 0
            snap["lanes"]["futures"]["counters"]["processed"] = 0
        report = summary(rows)
        self.assertGreater(report["counter_deltas"]["feed.ticks_received"], 0)
        self.assertFalse(report["observation_complete"])
        self.assertEqual(report["failed_checks"]["INDEPENDENT_PIPELINE_NO_PROGRESS"], 3)
        self.assertCountEqual(report["independent_progress_missing"], [
            "callback.3:1.processed_batches", "lane.futures.accepted", "lane.futures.processed"])
        self.assertGreater(report["independent_progress_deltas"]["callback.3:0.processed_batches"], 0)

    def test_durable_ack_or_sqlite_stall_fails_evidence_even_with_live_feed(self):
        for section, key, expected in (
                ("state_counters", "durable_admitted_ticks", "state.durable_admitted_ticks"),
                ("journal", "append_ack_count", "journal.append_ack_count"),
                ("journal", "sqlite_committed", "journal.sqlite_committed")):
            with self.subTest(key=key):
                rows = [sample(i) for i in range(61)]
                for row in rows:
                    snap = row["snapshot"]
                    target = snap[section] if section == "state_counters" else snap[section]["counters"]
                    target[key] = 0
                report = summary(rows)
                self.assertFalse(report["observation_complete"])
                self.assertEqual(report["independent_progress_missing"], [expected])

    def test_window_progress_does_not_require_every_sample_or_equal_stage_counts(self):
        rows = [sample(i) for i in range(61)]
        for i, row in enumerate(rows):
            # A temporarily quiet group is acceptable if it makes progress
            # across the full observation window without integrity faults.
            row["snapshot"]["callbacks"]["3:2"]["counters"]["processed_batches"] = int(i >= 30)
        report = summary(rows)
        self.assertTrue(report["observation_complete"], report["failed_checks"])
        self.assertEqual(report["independent_progress_missing"], [])
        self.assertEqual(report["independent_progress_deltas"]["callback.3:2.processed_batches"], 1)

    def test_resource_reader_numeric_allowlist_and_process_identity(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            proc = root / "proc"
            proc.mkdir()
            process = proc / "42"
            process.mkdir()
            # Fields 3 onward, including a process name with a parenthesis.
            tail = ["0"] * 22
            tail[0], tail[11], tail[12] = "S", "40", "10"
            tail[17], tail[19], tail[21] = "4", "123", "5"
            (process / "stat").write_text("42 (private process) name) " + " ".join(tail))
            (proc / "meminfo").write_text(
                "MemTotal: 4096 kB\nMemAvailable: 2048 kB\nSwapTotal: 1024 kB\nSwapFree: 512 kB\n")
            cgroups = root / "cgroups"
            service = cgroups / probe.SERVICE
            service.mkdir(parents=True)
            (service / "cpu.stat").write_text("usage_usec 200\nthrottled_usec 10\n")
            (service / "memory.events").write_text("oom_kill 0\n")
            (service / "memory.current").write_text("4096")
            (service / "io.stat").write_text("8:0 rbytes=10 wbytes=20\n8:1 rbytes=30 wbytes=40\n")
            data = probe.read_resources(42, proc=proc, cgroups=cgroups, filesystem=root)
            self.assertEqual(data["process_start_ticks"], 123)
            self.assertEqual(data["process_cpu_ticks"], 50)
            self.assertEqual(data["process_threads"], 4)
            self.assertEqual(data["host_memory_available_bytes"], 2048 * 1024)
            self.assertEqual(data["services"][probe.SERVICE]["io_write_bytes"], 60)
            self.assertIsNone(data["services"]["algo-analytics.service"])
            self.assertNotIn("private process", json.dumps(data))

    @staticmethod
    def resource_sample(index):
        return {
            "process_start_ticks": 123, "process_cpu_ticks": 100 + index * 750,
            "clock_ticks_per_second": 100, "process_threads": 8,
            "process_rss_bytes": 1000 + index, "host_memory_total_bytes": 4000,
            "host_memory_available_bytes": 3000, "host_swap_total_bytes": 2000,
            "host_swap_free_bytes": 1500, "disk_total_bytes": 100000,
            "disk_available_bytes": 70000 - index,
            "services": {probe.SERVICE: {
                "cpu_usage_usec": index * 1000, "cpu_throttled_usec": index * 2,
                "memory_bytes": 1000 + index, "oom_kills": 0,
                "io_read_bytes": index * 10, "io_write_bytes": index * 20}},
        }

    def test_resource_summary_reports_cpu_api_and_service_deltas(self):
        rows = [sample(i) for i in range(61)]
        for i, row in enumerate(rows):
            row["resources"] = self.resource_sample(i)
            row["api_duration_ms"] = 10 + i
        report = summary(rows)
        self.assertTrue(report["observation_complete"], report["failed_checks"])
        resources = report["resource_evidence"]
        self.assertTrue(resources["complete"])
        self.assertEqual(resources["process_cpu_percent_one_core"], {"min": 50.0, "max": 50.0})
        self.assertEqual(resources["api_duration_ms"], {"min": 10, "max": 70})
        self.assertEqual(resources["services"][probe.SERVICE]["counter_deltas"]["io_write_bytes"], 1200)
        self.assertEqual(resources["services"]["algo-analytics.service"]["samples"], 0)
        self.assertIsNone(resources["services"]["algo-analytics.service"]["counter_deltas"]["oom_kills"])

    def test_resource_missing_sample_or_process_replacement_fails_evidence(self):
        rows = [sample(i) for i in range(61)]
        for i, row in enumerate(rows):
            row["resources"] = self.resource_sample(i)
            row["api_duration_ms"] = 10
        rows[20]["resources"] = None
        report = summary(rows)
        self.assertIn("RESOURCE_EVIDENCE_INCOMPLETE", report["failed_checks"])
        rows[20]["resources"] = self.resource_sample(20)
        rows[30]["resources"]["process_start_ticks"] = 124
        report = summary(rows)
        self.assertIn("RESOURCE_EVIDENCE_INCOMPLETE", report["failed_checks"])
        self.assertTrue(report["resource_evidence"]["process_identity_changed"])

    def test_storage_means_use_window_deltas_and_exclude_cached_spool_samples(self):
        rows = []
        for i in range(61):
            data = payload(i)
            journal = data["shared_runner"]["observation_journal"]
            recorder = journal["recorder"]
            recorder.update({
                "append_ack_count": 100 + i * 10,
                "append_ack_total_ns": 500_000_000 + i * 20_000_000,
                "append_fsync_count": 20 + i * 2,
                "append_fsync_total_ns": 200_000_000 + i * 8_000_000,
                "spool_snapshot_consistent": True,
                "spool": {"fsync_count": 20 + i * 2, "fsync_total_ns": 100_000_000 + i * 4_000_000,
                          "fsync_max_ns": 9_000_000, "path": "private-spool-path"},
            })
            journal["consumer_checkpoints"] = {"metrics": {"save_noops": i, "save_writes": i * 2}}
            rows.append(sample(i, data))
        report = summary(rows)
        storage = report["storage_evidence"]
        self.assertTrue(report["observation_complete"], report["failed_checks"])
        self.assertEqual(storage["recorder_window_mean_ms"]["append_ack_per_record"], 2.0)
        self.assertEqual(storage["recorder_window_mean_ms"]["append_batch_elapsed"], 4.0)
        self.assertEqual(storage["spool_phase_evidence"]["fsync"]["window_mean_ms"], 2.0)
        self.assertEqual(storage["spool_phase_evidence"]["fsync"]["sampled_lifetime_max_ns"], 9_000_000)
        self.assertEqual(storage["checkpoint_store_counter_deltas"]["save_noops"], 60)
        self.assertNotIn("private-spool-path", json.dumps(rows))
        rows[20]["snapshot"]["journal"]["spool_snapshot_consistent"] = False
        rows[20]["snapshot"]["journal"]["spool_phases"] = {}
        storage = summary(rows)["storage_evidence"]
        self.assertEqual(storage["spool_consistent_samples"], 60)
        self.assertIsNone(storage["spool_phase_evidence"]["fsync"]["window_mean_ms"])
        self.assertEqual(storage["spool_phase_evidence"]["fsync"]["samples_present"], 60)

    def test_ack_timeout_and_late_durable_commit_are_not_clean_integrity(self):
        rows = [sample(i) for i in range(61)]
        counters = rows[-1]["snapshot"]["journal"]["counters"]
        counters["append_ack_timeout_count"] = 1
        counters["append_late_durable_count"] = 2
        report = summary(rows)
        self.assertFalse(report["observation_complete"])
        self.assertEqual(report["integrity_counter_increases"]["journal.append_ack_timeout_count"], 1)
        self.assertEqual(report["integrity_counter_increases"]["journal.append_late_durable_count"], 2)

    def test_optional_storage_counter_reset_is_not_reported_as_a_valid_delta(self):
        rows = [sample(i) for i in range(61)]
        for i, row in enumerate(rows):
            row["snapshot"]["journal"]["checkpoint_metrics"]["save_writes"] = i
        rows[30]["snapshot"]["journal"]["checkpoint_metrics"]["save_writes"] = 0
        result = summary(rows)["storage_evidence"]
        self.assertIsNone(result["checkpoint_store_counter_deltas"]["save_writes"])

    def test_iv_telegram_ready_without_new_attempt_is_not_delivery_failure(self):
        rows = []
        for i in range(61):
            data = payload(i)
            runtime = data["runtime"]
            runtime["telegram_alerts_enabled"] = True
            runtime["telegram_configured"] = True
            runtime["telegram_delivery"] = {
                "status": "SENT", "worker_alive": True,
                "supported_underlyings": ["NIFTY", "BANKNIFTY"],
                "by_underlying": {"NIFTY": {"status": "SENT",
                    "last_attempt_ns": (START_MS - 1000) * 1_000_000,
                    "event_id": "private-event", "last_error": "private-error"}},
                "chat_id": "private-recipient",
            }
            rows.append(sample(i, data))
        report = summary(rows)
        self.assertTrue(report["observation_complete"], report["failed_checks"])
        telegram = report["iv_telegram_evidence"]
        self.assertTrue(telegram["readiness_complete"])
        self.assertEqual(telegram["by_underlying"]["NIFTY"]["delivery_evidence"],
                         "NO_NEW_ATTEMPT_OBSERVED")
        self.assertEqual(telegram["by_underlying"]["BANKNIFTY"]["sampled_distinct_attempts"], 0)
        for secret in ("private-event", "private-error", "private-recipient"):
            self.assertNotIn(secret, json.dumps(rows))

    def test_iv_telegram_window_deduplicates_attempts_and_rejects_future_timestamps(self):
        rows = [sample(i) for i in range(61)]
        for i, row in enumerate(rows):
            telegram = row["snapshot"]["telegram"]
            telegram["by_underlying"]["NIFTY"] = {
                "status": "SENT", "last_attempt_ns": (START_MS + 15_000) * 1_000_000}
            telegram["by_underlying"]["BANKNIFTY"] = {
                "status": "RETRY", "last_attempt_ns": (START_MS + 30_000) * 1_000_000}
        rows[30]["snapshot"]["telegram"]["by_underlying"]["BANKNIFTY"] = {
            "status": "SENT", "last_attempt_ns": (START_MS + 999_999) * 1_000_000}
        result = summary(rows)["iv_telegram_evidence"]
        self.assertFalse(result["readiness_complete"])
        self.assertEqual(result["by_underlying"]["NIFTY"]["sampled_outcomes"], {"SENT": 1})
        self.assertEqual(result["by_underlying"]["BANKNIFTY"]["sampled_outcomes"], {"RETRY": 1})
        self.assertEqual(result["by_underlying"]["BANKNIFTY"]["delivery_evidence"], "ATTEMPT_OBSERVED")

    def test_iv_telegram_conflicting_sampled_attempt_is_not_counted_as_sent(self):
        rows = [sample(i) for i in range(61)]
        stamp = (START_MS + 15_000) * 1_000_000
        rows[1]["snapshot"]["telegram"]["by_underlying"]["NIFTY"] = {
            "status": "SENT", "last_attempt_ns": stamp}
        rows[2]["snapshot"]["telegram"]["by_underlying"]["NIFTY"] = {
            "status": "UNCERTAIN", "last_attempt_ns": stamp}
        result = summary(rows)["iv_telegram_evidence"]["by_underlying"]["NIFTY"]
        self.assertEqual(result["conflicting_attempts"], 1)
        self.assertEqual(result["sampled_outcomes"], {})
        self.assertEqual(result["delivery_evidence"], "ATTEMPT_OBSERVED")

    def test_independent_scanner_reports_per_symbol_and_telegram_deltas(self):
        rows = [sample(i) for i in range(61)]
        for i, row in enumerate(rows):
            name = tuple(probe.SCANNER_PATHS)[i % 3]
            data = {"runner_status": "AUTO ON", "scanner_active": True,
                    "order_routing_enabled": False, "owns_broker_websocket": False,
                    "generation": "private-generation", "worker_instance": "private-instance",
                    "processing_ms": 4.5, "symbols": [
                        {"underlying": "NIFTY", "evaluations": i * 2, "status": "CALCULATED",
                         "price": 123.45},
                        {"underlying": "BANKNIFTY", "evaluations": i, "status": "CALCULATED"}],
                    "telegram": {"status": "READY", "configured": True, "sent": i,
                                 "pending": 0, "chat_id": "private-recipient"}}
            if name == "EARLY_IMPULSE_PRO":
                data = {"status": "FEED_OBSERVED", "scanner_active": True,
                        "order_routing_enabled": False, "feed_epoch": 1,
                        "runner": {"evaluations": i, "aligned_evaluations": i}}
            row["scanner_observation"] = {"name": name, "error": None,
                                          "snapshot": probe.extract_scanner(name, data)}
        evidence = summary(rows)["independent_scanner_evidence"]
        self.assertEqual(evidence["VPT_X"]["successful_samples"], 20)
        self.assertEqual(evidence["VPT_X"]["evaluation_deltas_by_symbol"]["NIFTY"], 114)
        self.assertEqual(evidence["POSITIONING"]["telegram_counter_deltas"]["sent"], 57)
        self.assertIsNone(evidence["EARLY_IMPULSE_PRO"]["telegram_counter_deltas"]["sent"])
        self.assertEqual(evidence["EARLY_IMPULSE_PRO"]["counter_deltas"]["evaluations"], 60)
        for secret in ("private-generation", "private-instance", "private-recipient", "123.45"):
            self.assertNotIn(secret, json.dumps(rows))

    def test_independent_scanner_reset_or_missing_sample_invalidates_deltas(self):
        rows = [sample(i) for i in range(61)]
        for i, row in enumerate(rows[:3]):
            row["scanner_observation"] = {"name": "POSITIONING", "error": None,
                "snapshot": probe.extract_scanner("POSITIONING", {
                    "generation": "g1", "worker_instance": "w1",
                    "performance": {"cycles": i}, "telegram": {"sent": i}})}
        self.assertEqual(summary(rows)["independent_scanner_evidence"]["POSITIONING"]
                         ["counter_deltas"]["cycles"], 2)
        rows[1]["scanner_observation"]["snapshot"]["worker_instance_hash"] = "different"
        result = summary(rows)["independent_scanner_evidence"]["POSITIONING"]
        self.assertFalse(result["stable_observed_identity"])
        self.assertIsNone(result["counter_deltas"]["cycles"])
        rows[1]["scanner_observation"] = {"name": "POSITIONING", "error": "NETWORK_ERROR", "snapshot": None}
        result = summary(rows)["independent_scanner_evidence"]["POSITIONING"]
        self.assertEqual(result["successful_samples"], 2)
        self.assertIsNone(result["telegram_counter_deltas"]["sent"])

    def test_scanner_sampling_rotates_once_per_primary_sample_and_skips_closed_session(self):
        class Clock:
            value = 0.0
            def now(self):
                return self.value
            def wall(self):
                return int((START_MS / 1000 + self.value) * 1e9)
            def sleep(self, seconds):
                self.value += seconds
        clock = Clock()
        calls = []
        def primary():
            data = payload()
            data["sampled_at_ms"] = clock.wall() // 1_000_000
            return data, None
        def scanner(name):
            calls.append(name)
            return {}, None
        identity = {"deployed_sha": SHA, "main_pid": 4}
        report = probe.capture(SHA, "baseline", identity_reader=lambda _: identity,
            fetcher=primary, monotonic=clock.now, wall_ns=clock.wall, sleep=clock.sleep,
            scanner_reader=scanner)
        self.assertEqual(len(calls), len(report["samples"]))
        self.assertEqual(calls[:6], list(probe.SCANNER_PATHS) * 2)
        calls.clear()
        clock.value = 0.0
        def closed():
            data, error = primary()
            data["market_open"] = False
            return data, error
        probe.capture(SHA, "baseline", identity_reader=lambda _: identity,
            fetcher=closed, monotonic=clock.now, wall_ns=clock.wall, sleep=clock.sleep,
            scanner_reader=scanner)
        self.assertEqual(calls, [])

    def test_same_expiry_roster_rotation_and_sampler_stall_are_visible(self):
        rows = [sample(i) for i in range(61)]
        for i in range(20, 61):
            data = payload(i)
            feed = data["runtime"]["option_chains"]["NIFTY_WEEKLY"]["option_feed"]
            feed["tokens"][0] = "new-token"
            data["runtime"]["option_chains"]["NIFTY_WEEKLY"]["sampler"]["sampled_at_ns"] = START_MS * 1_000_000
            rows[i] = sample(i, data)
        report = summary(rows)
        self.assertEqual(report["roster_changes"], 1)
        self.assertEqual(report["expiry_rotations"], 0)
        self.assertIn("NIFTY_WEEKLY_SAMPLER_NOT_ADVANCING", report["failed_checks"])

    def test_capture_schedule_with_simulated_latency_and_revision_fence(self):
        class Clock:
            value = 0.0
            calls = 0
            def now(self):
                return self.value
            def wall(self):
                return int((START_MS / 1000 + self.value) * 1e9)
            def sleep(self, seconds):
                self.value += seconds
            def get(self):
                index = self.calls
                self.calls += 1
                data = payload(index)
                data["sampled_at_ms"] = self.wall() // 1_000_000
                self.value += 0.25
                return data, None
        clock = Clock()
        identity = {"deployed_sha": SHA, "main_pid": 4}
        report = probe.capture(SHA, "baseline", identity_reader=lambda _: identity, fetcher=clock.get,
                               monotonic=clock.now, wall_ns=clock.wall, sleep=clock.sleep)
        self.assertEqual(clock.calls, 61)
        self.assertGreaterEqual(report["duration_seconds"], 900)
        self.assertTrue(report["summary"]["observation_complete"], report["summary"]["failed_checks"])
        with self.assertRaises(ValueError):
            probe.capture(SHA, "pressure", duration=899, identity_reader=lambda _: identity)
        with self.assertRaises(ValueError):
            probe.capture("short-sha", "baseline", identity_reader=lambda _: identity)

    def test_missing_extended_resource_samples_fail_closed(self):
        rows = [sample(i) for i in range(61)]
        rows[0]["extended_resources"] = None
        result = summary(rows)
        self.assertFalse(result["observation_complete"])
        self.assertIn("EXTENDED_RESOURCE_EVIDENCE_INCOMPLETE", result["failed_checks"])
        self.assertFalse(result["extended_resource_evidence"]["production_certified"])

    def test_exact_repeat_is_not_integrity_error_but_durable_drop_is(self):
        rows = [sample(i) for i in range(61)]
        self.assertEqual(summary(rows)["integrity_counter_increases"], {})
        rows[-1]["snapshot"]["chains"]["NIFTY_WEEKLY"]["sampler"]["counters"]["history_persistence_dropped_count"] = 1
        result = summary(rows)
        self.assertIn("INTEGRITY_COUNTER_INCREASE", result["failed_checks"])
        self.assertEqual(result["integrity_counter_increases"]["NIFTY_WEEKLY.sampler.history_persistence_dropped_count"], 1)

    def test_aggregate_delivery_fault_not_hidden_by_empty_healthy_lanes(self):
        rows = [sample(i) for i in range(61)]
        for row in rows[30:]:
            row["snapshot"]["feed"]["delivery_errors"] = 9
            row["snapshot"]["feed"]["normalized_delivery_errors"] = 9
        result = summary(rows)
        self.assertFalse(result["observation_complete"])
        self.assertEqual(result["integrity_counter_increases"]["feed.delivery_errors"], 9)
        self.assertEqual(result["integrity_counter_increases"]["feed.normalized_delivery_errors"], 9)

    def test_new_lane_recovery_loss_and_callback_overflow_are_gated(self):
        rows = [sample(i) for i in range(61)]
        rows[-1]["snapshot"]["lanes"]["options"]["counters"]["recovery_discarded"] = 4
        rows[-1]["snapshot"]["lanes"]["options"]["counters"]["orphaned_claims_discarded"] = 1
        rows[-1]["snapshot"]["callbacks"]["3:0"]["counters"]["overflow_batches"] = 2
        result = summary(rows)
        for key, value in (("lane.options.recovery_discarded", 4),
                           ("lane.options.orphaned_claims_discarded", 1),
                           ("callback.3:0.overflow_batches", 2)):
            self.assertEqual(result["integrity_counter_increases"][key], value)
        self.assertIn("INTEGRITY_COUNTER_INCREASE", result["failed_checks"])

    def test_lane_or_callback_generation_change_fences_unsegmented_delta(self):
        rows = [sample(i) for i in range(61)]
        for row in rows[30:]:
            row["snapshot"]["lanes"]["options"]["gauges"]["lane_generation"] = 3
            row["snapshot"]["callbacks"]["3:1"]["gauges"]["generation"] = 3
        result = summary(rows)
        self.assertEqual(result["generation_changes"], {"lane.options.lane_generation": 1, "callback.3:1.generation": 1})
        self.assertIn("UNSEGMENTED_GENERATION_CHANGE", result["failed_checks"])
        self.assertFalse(result["observation_complete"])

    def test_missing_new_evidence_is_not_a_clean_pass(self):
        rows = [sample(i) for i in range(61)]
        data = payload(20)
        del data["shared_runner"]["lifecycle"]["shared_websocket"]["delivery_errors"]
        del data["shared_runner"]["event_transport"]["lanes"]["options"]["recovery_rejected"]
        del data["shared_runner"]["lifecycle"]["shared_websocket"]["callback_dispatch_by_group"]["3:2"]
        rows[20] = sample(20, data)
        result = summary(rows)
        self.assertIn("feed_counter_present", result["failed_checks"])
        self.assertIn("lane_options", result["failed_checks"])
        self.assertIn("callback_3:2", result["failed_checks"])
        self.assertIn("MISSING_COUNTER_SAMPLES", result["failed_checks"])
        self.assertFalse(result["observation_complete"])

    def test_native_iv_sampled_coverage_is_reported_separately(self):
        rows = [sample(i) for i in range(61)]
        rows[20]["snapshot"]["chains"]["NIFTY_WEEKLY"]["broker_iv"]["fresh_contracts"] = 24
        result = summary(rows)
        self.assertEqual(result["sampled_gauge_min"]["NIFTY_WEEKLY.broker_iv.fresh_contracts"], 24)
        self.assertEqual(result["sampled_gauge_max"]["NIFTY_WEEKLY.broker_iv.fresh_contracts"], 26)
        self.assertEqual(result["sampled_gauge_min"]["feed.option_fresh"], 44)

    def test_compare_recomputes_hashes_and_exact_same_runtime_windows(self):
        from datetime import datetime, timezone
        identity = {"deployed_sha": SHA, "checkout_sha": SHA, "main_pid": 3,
                    "start_monotonic_us": 1, "restarts": 0, "kernel": "test",
                    "host_id_sha256": "b"*64, "boot_id_sha256": "c"*64}
        docs = []
        start_ms = START_MS
        with tempfile.TemporaryDirectory() as directory:
            paths = []
            for j, phase in enumerate(probe.PHASES):
                shift = j * 910_000
                rows = [sample(i) for i in range(61)]
                for row in rows:
                    row["wall_start_ms"] += shift
                    row["wall_end_ms"] += shift
                    row["snapshot"]["sampled_at_ms"] += shift
                computed = probe.summarize(rows, duration=900, interval=15,
                    identity_start=identity, identity_end=identity)
                doc = {"schema_version": probe.SCHEMA_VERSION, "evidence_kind": "market_hours_integrity_observation",
                       "collector_sha256": probe.collector_sha256(),
                       "phase": phase, "expected_sha": SHA, "identity_start": copy.deepcopy(identity),
                       "identity_end": copy.deepcopy(identity),
                       "started_at": datetime.fromtimestamp((start_ms+shift)/1000, timezone.utc).isoformat(),
                       "ended_at": datetime.fromtimestamp((start_ms+shift+901_000)/1000, timezone.utc).isoformat(),
                       "duration_seconds": 901, "requested_duration_seconds": 900, "interval_seconds": 15,
                       "samples": rows, "summary": computed}
                docs.append(doc)
                path = Path(directory) / (phase + ".json")
                path.write_text(json.dumps(doc))
                paths.append(path)
            result = probe.compare_captures(paths, SHA)
            self.assertTrue(result["observation_complete"], result)
            self.assertFalse(result["production_certified"])
            self.assertEqual(len(result["phase_artifacts"]["baseline"]["sha256"]), 64)
            # Mixed extended-resource phases cannot certify continuity.
            docs[1]["samples"][0]["extended_resources"] = None
            paths[1].write_text(json.dumps(docs[1]))
            self.assertIn("CROSS_PHASE_RESOURCE_EVIDENCE_MODE", probe.compare_captures(paths, SHA)["failed_checks"])
            del docs[1]["samples"][0]["extended_resources"]
            paths[1].write_text(json.dumps(docs[1]))
            original = copy.deepcopy(docs)
            for j, doc in enumerate(docs):
                for i, row in enumerate(doc["samples"]):
                    ipc = probe.extract(isolated_payload(i))["journal"]["ipc"]
                    ipc["gauges"]["process_generation"] = 1 if j < 2 else 2
                    row["snapshot"]["journal"].update(isolated_recorder=True, ipc=ipc)
                    row["snapshot"]["checks"]["isolated_recorder_ipc"] = True
                doc["summary"] = probe.summarize(doc["samples"], duration=900, interval=15,
                    identity_start=identity, identity_end=identity)
                self.assertTrue(doc["summary"]["observation_complete"], doc["summary"]["failed_checks"])
                paths[j].write_text(json.dumps(doc))
            self.assertIn("CROSS_PHASE_IPC_GENERATION", probe.compare_captures(paths, SHA)["failed_checks"])
            docs = original
            for j, doc in enumerate(docs):
                paths[j].write_text(json.dumps(doc))
            docs[2]["identity_start"]["main_pid"] = 4
            docs[2]["identity_end"]["main_pid"] = 4
            paths[2].write_text(json.dumps(docs[2]))
            result = probe.compare_captures(paths, SHA)
            self.assertIn("recovery_CROSS_PHASE_IDENTITY", result["failed_checks"])
            docs[1]["summary"]["observation_complete"] = False
            paths[1].write_text(json.dumps(docs[1]))
            result = probe.compare_captures(paths, SHA)
            self.assertIn("pressure_OBSERVATION_INCOMPLETE_OR_MISMATCH", result["failed_checks"])
            docs[0]["collector_sha256"] = "f" * 64
            paths[0].write_text(json.dumps(docs[0]))
            with self.assertRaisesRegex(ValueError, "PHASE_OR_REVISION_MISMATCH"):
                probe.compare_captures(paths, SHA)

    def test_scanner_http_paths_are_fixed_and_unknown_scanner_fails_closed(self):
        from unittest.mock import patch
        expected = {
            "EARLY_IMPULSE_PRO": "/api/v1/early-impulse/status",
            "POSITIONING": "/api/v1/scanner/positioning/live",
            "VPT_X": "/api/v1/scanner/vpt-x/live",
        }
        with patch.object(probe, "fetch_status", return_value=({"status": "ok"}, None)) as fetch:
            for name, path in expected.items():
                self.assertEqual(probe.fetch_scanner(name), ({"status": "ok"}, None))
                fetch.assert_called_with(timeout=1.0, url="http://127.0.0.1:8000" + path)
            with self.assertRaisesRegex(ValueError, "UNKNOWN_SCANNER"):
                probe.fetch_scanner("https://example.invalid")
            self.assertEqual(fetch.call_count, 3)

    def test_http_capture_is_get_only_no_redirect_and_size_limit(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from threading import Thread
        from unittest.mock import patch
        requests = []
        response = [200, b'{"status":"ok"}']
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append(self.path)
                code, raw = response
                self.send_response(code)
                if code == 302:
                    self.send_header("Location", "/do-not-follow")
                self.end_headers()
                try:
                    self.wfile.write(raw)
                except (BrokenPipeError, ConnectionResetError):
                    pass
            def log_message(self, *args):
                pass
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with patch.object(probe, "URL", f"http://127.0.0.1:{server.server_port}/status"):
                self.assertEqual(probe.fetch_status(), ({"status": "ok"}, None))
                response[:] = [302, b""]
                self.assertEqual(probe.fetch_status(), (None, "HTTP_ERROR"))
                response[:] = [200, b"not json"]
                self.assertEqual(probe.fetch_status(), (None, "INVALID_JSON"))
                response[:] = [200, b"x" * 4_000_001]
                self.assertEqual(probe.fetch_status(), (None, "RESPONSE_TOO_LARGE"))
            self.assertEqual(requests, ["/status"] * 4)
        finally:
            server.shutdown()
            server.server_close()
            worker.join(2)

    def test_revision_marker_is_required_and_dirty_runtime_rejected(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as root:
            marker = Path(root) / "deployed"
            marker.write_text("b" * 40)
            with patch.object(probe, "MARKER", marker), patch.object(probe, "command", return_value=SHA):
                with self.assertRaisesRegex(ValueError, "DEPLOYED_REVISION_MISMATCH"):
                    probe.read_identity(SHA)
            marker.write_text(SHA)
            with patch.object(probe, "MARKER", marker), patch.object(probe, "command", side_effect=[SHA, " M backend/app/main.py"]):
                with self.assertRaisesRegex(ValueError, "TRACKED_RUNTIME_DIRTY"):
                    probe.read_identity(SHA)


if __name__ == "__main__":
    unittest.main()

