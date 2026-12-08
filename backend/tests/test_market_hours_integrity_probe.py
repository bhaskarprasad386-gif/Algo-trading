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
                       "collector_sha256": probe.collector_sha256(), "resource_evidence_enabled": False,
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



class ResourceEvidenceTests(unittest.TestCase):
    def resource_fixture(self, root, index):
        proc = root / "proc"
        group = root / "cgroup" / "system.slice" / probe.SERVICE
        proc.mkdir(exist_ok=True)
        group.mkdir(parents=True, exist_ok=True)
        (proc / "pressure").mkdir(exist_ok=True)
        pressure = "some avg10=1.25 avg60=0.10 avg300=0.00 total=123\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
        for kind in ("cpu", "memory", "io"):
            (proc / "pressure" / kind).write_text(pressure)
            (group / (kind + ".pressure")).write_text(pressure)
        (proc / "meminfo").write_text("MemTotal: 4000000 kB\nMemAvailable: 2500000 kB\nSwapTotal: 10000 kB\nSwapFree: 9000 kB\n")
        (proc / "stat").write_text(f"cpu {1000+index*400} 0 100 {2000+index*600} 0 0 0 0 0 0\n")
        (proc / "vmstat").write_text(f"pswpin {index}\npswpout 0\noom_kill 0\n")
        (group / "cpu.stat").write_text("\n".join(f"{key} {index*3_000_000 if key == 'usage_usec' else index}"
                                                   for key in probe.CPU_FIELDS))
        (group / "cpu.max").write_text("50000 100000")
        (group / "memory.stat").write_text("anon 100000000\nfile 200000000\nkernel 30000000\nslab 10000000\nshmem 1000\nsock 0\n")
        (group / "memory.events").write_text("low 0\nhigh 3\nmax 0\noom 0\noom_kill 0\n")
        for key, val in {"memory.current": "330001000", "memory.peak": "340000000",
                         "memory.high": "max", "memory.max": "512000000",
                         "memory.swap.current": "0", "pids.current": "12", "pids.max": "32"}.items():
            (group / key).write_text(val)
        fields = {unit: {"Id": unit, "LoadState": "not-found", "ActiveState": "inactive",
                          "secret": "secret-value"} for unit in probe.RESOURCE_UNITS}
        fields[probe.SERVICE].update({"LoadState": "loaded", "ActiveState": "active",
                                      "MainPID": "42", "ExecMainStartTimestampMonotonic": "123",
                                      "NRestarts": "0", "ControlGroup": "/system.slice/" + probe.SERVICE})
        clock = iter([10**9+index*15*10**9, 10**9+index*15*10**9+1234])
        return probe.collect_resource_sample(cgroup_root=root / "cgroup", proc=proc,
                                             unit_reader=lambda: fields, clock=lambda: next(clock))

    def test_resource_attribution_and_delta_math(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [{"resources": self.resource_fixture(root, i)} for i in range(3)]
            summary = probe.summarize_resource_samples(rows)
            self.assertTrue(summary["complete"], summary["failed_checks"])
            self.assertEqual(summary["host"]["cpu_busy_pct"], 40)
            self.assertEqual(summary["units"][probe.SERVICE]["cpu_cores_mean"], .2)
            unit = summary["units"][probe.SERVICE]
            self.assertEqual(unit["memory_bytes_max"], 330001000)
            self.assertEqual(unit["memory_anon_bytes_max"], 100000000)
            self.assertEqual(unit["memory_file_bytes_max"], 200000000)
            self.assertEqual(unit["local_limits"]["cpu_max"]["quota_usec"], 50000)
            self.assertFalse(summary["units"]["algo-vptx.service"]["observed_active"])
            self.assertEqual(rows[0]["resources"]["collection_ns"], 1234)
            self.assertNotIn("secret-value", json.dumps(rows))
            self.assertFalse(summary["production_certified"])

    def test_resource_capture_identity_bound_and_invalid_psi_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [{"resources": self.resource_fixture(root, i)} for i in range(3)]
            identity = {"main_pid": 42, "start_monotonic_us": 123, "restarts": 0}
            self.assertTrue(probe.summarize_resource_samples(rows, identity=identity)["complete"])
            identity["main_pid"] = 43
            rows[1]["resources"]["host"]["pressure"]["io"]["some"]["avg10_pct"] = 200
            result = probe.summarize_resource_samples(rows, identity=identity)
            self.assertIn(probe.SERVICE + ".capture_identity_mismatch", result["failed_checks"])
            self.assertIn("HOST_PSI_MISSING", result["failed_checks"])

    def test_compare_rejects_mixed_resource_evidence_modes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            identity = {"deployed_sha": SHA, "checkout_sha": SHA, "main_pid": 42,
                        "start_monotonic_us": 123, "restarts": 0, "kernel": "test",
                        "host_id_sha256": "b"*64, "boot_id_sha256": "c"*64}
            resources = [self.resource_fixture(root, i) for i in range(61)]
            paths = []
            for j, phase in enumerate(probe.PHASES):
                shift = j * 910_000
                rows = [sample(i) for i in range(61)]
                for i, row in enumerate(rows):
                    row["wall_start_ms"] += shift
                    row["wall_end_ms"] += shift
                    row["snapshot"]["sampled_at_ms"] += shift
                    if j != 1:
                        row["resources"] = copy.deepcopy(resources[i])
                        row["resources"]["sample_monotonic_ns"] += shift * 1_000_000
                computed = probe.summarize(rows, duration=900, interval=15,
                    identity_start=identity, identity_end=identity)
                if j != 1:
                    computed["resources"] = probe.summarize_resource_samples(rows, duration=900, interval=15, identity=identity)
                    self.assertTrue(computed["resources"]["complete"])
                doc = {"schema_version": probe.SCHEMA_VERSION, "evidence_kind": "market_hours_integrity_observation",
                       "collector_sha256": probe.collector_sha256(), "resource_evidence_enabled": j != 1,
                       "phase": phase, "expected_sha": SHA, "identity_start": identity, "identity_end": identity,
                       "started_at": datetime.fromtimestamp((START_MS+shift)/1000, timezone.utc).isoformat(),
                       "ended_at": datetime.fromtimestamp((START_MS+shift+901_000)/1000, timezone.utc).isoformat(),
                       "duration_seconds": 901, "requested_duration_seconds": 900, "interval_seconds": 15,
                       "samples": rows, "summary": computed}
                path = root / (phase + ".json")
                path.write_text(json.dumps(doc))
                paths.append(path)
            report = probe.compare_captures(paths, SHA)
            self.assertEqual(report["failed_checks"], ["CROSS_PHASE_RESOURCE_EVIDENCE_MODE"])
            self.assertFalse(report["observation_complete"])

    def test_resource_missing_reset_oom_restarts_and_psi_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rows = [{"resources": self.resource_fixture(root, i)} for i in range(3)]
            latest = rows[-1]["resources"]
            latest["units"][probe.SERVICE]["identity"]["restarts"] = 1
            latest["units"][probe.SERVICE]["metrics"]["cpu"]["usage_usec"] = 0
            latest["units"][probe.SERVICE]["metrics"]["memory_events"]["oom_kill"] = 1
            latest["host"]["pressure"]["cpu"] = None
            report = probe.summarize_resource_samples(rows)
            self.assertFalse(report["complete"])
            for key in ("HOST_PSI_MISSING", probe.SERVICE+".identity_changed_or_missing",
                        probe.SERVICE+".cpu.usage_usec.reset", probe.SERVICE+".oom_increase"):
                self.assertIn(key, report["failed_checks"])

    def test_invalid_cgroup_path_and_symlink_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.resource_fixture(root, 0)
            cgroup = root / "cgroup"
            for invalid in ("/../"+probe.SERVICE, "/system.slice/other.service", "//"+probe.SERVICE):
                with self.assertRaises((ValueError, OSError)):
                    probe.cgroup_path(cgroup, invalid, probe.SERVICE)
            link = root / "link"
            link.symlink_to(root / "proc" / "meminfo")
            self.assertIsNone(probe.read_optional(link, lambda raw: raw))
            broken = probe.read_systemd_units  # no live systemctl invocation
            self.assertTrue(callable(broken))

    def test_psi_validation_no_invalid_numbers_or_duplicate_rows(self):
        for invalid in ("some avg10=nan total=1", "some avg10=101 total=1",
                        "full avg10=1 total=1", "some avg10=1 avg10=2 total=1"):
            with self.assertRaises(ValueError):
                probe.parse_pressure(invalid)


if __name__ == "__main__":
    unittest.main()
