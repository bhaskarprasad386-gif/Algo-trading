"""Synthetic detached evidence only; no VPS, network or production service."""
from copy import deepcopy
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from app.backtesting import iv_replay_release as release
from app.backtesting import iv_replay_qualification as q
from app.backtesting.iv_replay_benchmark import benchmark

SHA="a"*40
LIVE="b"*40
HOST="c"*64
BOOT="d"*64


def qualification():
    return {"contract":q.CONTRACT,"status":"QUALIFIED_OFFLINE_WORKER","real_market_data_used":False,
            "evaluator_executed":False,"live_feed_continuity_certified":False,"production_recorder_certified":False,
            "checks":{"internet_socket_families_denied":{"AF_INET":True,"AF_INET6":True},
                      "protected_paths_inaccessible":True,"research_roots_read_only":True,"private_output_roundtrip":True,
                      "private_run_ipc_isolated":True,"io_device_topology_verified":True},
            "context":{"code_sha":SHA,"machine_sha256":HOST,"boot_sha256":BOOT,"kernel_release":"test",
                "controls":{"cpu_quota_us":25000,"cpu_period_us":100000,"memory_max_bytes":768*1024**2,
                    "swap_max_bytes":0,"tasks_max":16,"device":"8:0","filesystem_device":"8:1","read_bytes_per_second":4*1024**2,
                    "write_bytes_per_second":1024**2,"cgroup":"/system.slice/algo-iv-offline-replay.service","dedicated_uid":1001}},
            "started_at":"2000-01-03T18:00:00+05:30","ended_at":"2000-01-03T18:01:00+05:30",
            "synthetic_reader_load":{"contract":"iv-replay-synthetic-reader-benchmark-v1","synthetic_only":True,
                "cadence_seconds":5,"indices":["NIFTY","BANKNIFTY"],**q.LOAD_COUNTS,
                "source_bytes":51425280,"fixture_generation_seconds":5,"reader_wall_seconds":15,
                "reader_cpu_seconds":5,"process_peak_rss_bytes_including_fixture":40*1024**2,
                "option_rows_per_second":14400,"actual_archive_or_vps_certified":False,
                "live_latency_measured":False,"evaluator_executed":False},
            "evaluator_bootstrap":{"contract":"iv-offline-evaluator-bootstrap-v1",
                "status":"EMPTY_INPUT_INITIALIZED_AND_REJECTED","memory_sqlite_connections":1,
                "bootstrap_seconds":2,"private_database_verified":True,"offline_settings_verified":True,
                "historical_data_used":False,"live_startup_modules_imported":False,
                "file_sqlite_connections":0,"socket_attempts":0,"process_spawn_attempts":0,
                "background_thread_starts":0,"live_module_import_attempts":0,
                "evaluator_frames":0,"signals_generated":0,"telegram_sent":0,"live_orders":0},
            "worker_resource_measurement":{"contract":"iv-replay-worker-resource-v1",
                "scope":"CURRENT_ISOLATED_ATTEMPT_BEFORE_PUBLICATION","wall_seconds":50,
                "live_feed_continuity_certified":False,"production_latency_measured":False,
                "cpu_delta":{"usage_usec":10000},"io_delta":{"wbytes":51425280},
                "memory_event_delta":{"oom":0,"oom_kill":0},"memory_peak_bytes":64*1024**2,
                "memory_current_bytes":50*1024**2,"process_peak_rss_bytes":40*1024**2}}


def benchmark_report():
    n=120
    return {"result":"PASS","expected":n,"accepted":n,"rejected":0,"healthy_consumer_delivered":n,
            "durable_committed":n,"recorder_process":True,"exact_live_fifo_by_key":True,
            "exact_durable_fifo_by_key":True,"latency_gate_scope":"PRIMARY_RECEIVE_TO_CONSUMER_COMPLETION_STRICT_MAX",
            "primary_live_latency":{"measurement":"NORMALIZED_RECEIVE_MONOTONIC_TO_PRIMARY_CONSUMER_CALLBACK_COMPLETION",
                "budget_ns":500_000_000,"expected":n,"violations":[],
                "lanes":{lane:{"expected":40,"sample_count":40,"invalid_clock_count":0,
                              "over_budget_count":0,"max_ns":500_000_000} for lane in release.LANES},
                "projection":{"ready":True,"error":None,"processed":n,"rejected":0,"overflow":0,
                              "invalid_clock_count":0,"over_500ms_count":0,"max_lag_ns":100},
                "consumer":{"status":"RUNNING","primary_live":True,"accepted":n,"processed":n,
                            "live_receive_to_callback_count":n,"rejected":0,"errors":0,
                            "live_receive_to_callback_clock_unavailable":0,"live_receive_to_callback_over_500ms":0,
                            "live_receive_to_callback_max_ns":100}},
            "recorder_ipc":{"ipc_acked":n,"ipc_ack_timeouts":0,"ipc_uncertain":0,"ipc_rejected":0},
            "historical_materialization":{"latency_budget_ms":None,"count":n,"ingress_timestamp_count":n,
                "invalid_clock_count":0,"over_budget_count":n,"max_ns":15_000_000_000}}


def scanner_summary():
    return {"observation_complete":True,"independent_scanner_evidence":{name:{
            "attempts":3,"successful_samples":3,"active_samples":3,"orders_off_samples":3,
            "no_owned_socket_samples":3,"stable_observed_identity":True,
            "evaluation_deltas_by_symbol":{"NIFTY":4,"BANKNIFTY":2},"counter_deltas":{"observer_errors":0}}
            for name in release.SCANNERS},
            "iv_evaluation_evidence":{"distinct_sampled_evaluation_timestamps":3}}


def observation(phase,day):
    a=f"2000-01-{day:02d}T10:00:00+05:30"
    identity={"deployed_sha":LIVE,"checkout_sha":LIVE,"host_id_sha256":HOST,"boot_id_sha256":BOOT,
              "kernel":"test","main_pid":1,"start_monotonic_us":1,"restarts":0}
    stamp=int(datetime.fromisoformat(a).timestamp()*1000)
    return {"schema_version":3,"evidence_kind":"market_hours_integrity_observation","phase":phase,
            "expected_sha":LIVE,"collector_sha256":"e"*64,"identity_start":identity,"identity_end":deepcopy(identity),
            "started_at":a,"ended_at":f"2000-01-{day:02d}T10:15:00+05:30",
            "requested_duration_seconds":900,"interval_seconds":15,"duration_seconds":900,
            "samples":[{"offset_seconds":0,"wall_start_ms":stamp,"wall_end_ms":stamp}],
            "summary":scanner_summary()}


def probe():
    # Adapter mock: the existing production collector itself has separate tests.
    return SimpleNamespace(SCHEMA_VERSION=3,collector_sha256=lambda:"e"*64,
                           valid_identity=lambda i,s:i["deployed_sha"]==s,
                           number=lambda v:v,count=lambda v:v,
                           summarize=lambda *a,**k:scanner_summary())


class ReleaseTests(unittest.TestCase):
    def test_no_date_synthetic_reader_full_minute_coverage(self):
        with TemporaryDirectory() as temp:
            r=benchmark(60,Path(temp))
        self.assertEqual(r["option_rows"],18000)
        self.assertEqual(r["frames"],750)
        self.assertEqual(r["spot_rows"],750)
        self.assertFalse(r["evaluator_executed"])

    def test_benchmark_refuses_nonempty_directory_without_touching_existing_files(self):
        with TemporaryDirectory() as temp:
            path=Path(temp)/"synthetic_iv.sqlite"
            path.write_bytes(b"existing")
            with self.assertRaisesRegex(ValueError,"empty scratch"):
                benchmark(60,Path(temp))
            self.assertEqual(path.read_bytes(),b"existing")

    def test_load_mandatory_and_no_partial_or_oom(self):
        doc=qualification()
        release.validate_worker_record(doc,SHA)
        for mutate in (lambda d:d.pop("synthetic_reader_load"),
                       lambda d:d.pop("evaluator_bootstrap"),
                       lambda d:d["evaluator_bootstrap"].update(evaluator_frames=1),
                       lambda d:d["evaluator_bootstrap"].update(bootstrap_seconds=100),
                       lambda d:d.update(contract="iv-offline-worker-qualification-v2"),
                       lambda d:d["synthetic_reader_load"].update(option_rows=215999),
                       lambda d:d["worker_resource_measurement"]["memory_event_delta"].update(oom=1),
                       lambda d:d["worker_resource_measurement"]["io_delta"].update(wbytes=0),
                       lambda d:d["context"]["controls"].update(cpu_quota_us=100000)):
            bad=deepcopy(doc); mutate(bad)
            with self.assertRaises(ValueError):
                release.validate_worker_record(bad,SHA)

    def test_live_strict_max_is_distinct_from_historical_latency(self):
        raw=benchmark_report()
        release.validate_benchmark(raw) # 15 seconds historical materialization is not a failure.
        for mutate in (lambda d:d["primary_live_latency"]["lanes"]["options"].update(max_ns=500_000_001),
                       lambda d:d["recorder_ipc"].update(ipc_acked=119),
                       lambda d:d.update(exact_durable_fifo_by_key=False),
                       lambda d:d["primary_live_latency"]["consumer"].update(errors=1),
                       lambda d:d["historical_materialization"].update(latency_budget_ms=500)):
            bad=deepcopy(raw); mutate(bad)
            with self.assertRaises(ValueError):
                release.validate_benchmark(bad)

    def test_independent_scanner_cannot_be_hidden_by_feed_progress(self):
        s=scanner_summary()
        release.validate_scanners(s)
        for k in release.SCANNERS:
            bad=deepcopy(s)
            bad["independent_scanner_evidence"][k]["evaluation_deltas_by_symbol"]["BANKNIFTY"]=0
            with self.assertRaisesRegex(ValueError,k):
                release.validate_scanners(bad)

    def test_bracketed_same_boot_and_sha_no_concurrent_replay(self):
        before=observation("baseline",3); after=observation("recovery",4)
        def run(doc,b=before,a=after,head=SHA):
            return release.review(doc,b,a,benchmark_report(),probe=probe(),replay_sha=SHA,
                                  deployed_sha=LIVE,benchmark_head_sha=head)
        result=run(qualification())
        self.assertFalse(result["production_certified"])
        self.assertFalse(result["authorizes_replay_or_deployment"])
        self.assertFalse(result["benchmark_origin_authenticated"])
        self.assertEqual(result["observed_deployed_sha"],LIVE)
        with self.assertRaisesRegex(ValueError,"head"):
            run(qualification(),head=LIVE)
        bad=qualification(); bad["context"]["boot_sha256"]="f"*64
        with self.assertRaisesRegex(ValueError,"host/boot"):
            run(bad)
        bad=qualification(); bad["started_at"]="2000-01-03T10:00:00+05:30"; bad["ended_at"]="2000-01-03T10:01:00+05:30"
        with self.assertRaisesRegex(ValueError,"market window"):
            run(bad)
        wrong=deepcopy(after); wrong["summary"]["observation_complete"]=False
        with self.assertRaisesRegex(ValueError,"summary"):
            run(qualification(),a=wrong)
        with self.assertRaisesRegex(ValueError,"bracket"):
            run(qualification(),a=observation("recovery",3))

    def test_pinned_evidence_rejects_tampered_bytes(self):
        with TemporaryDirectory() as temp:
            path=Path(temp)/"evidence.json"
            path.write_text(json.dumps(qualification()))
            pin=sha256(path.read_bytes()).hexdigest()
            self.assertEqual(release.pinned_json(path,pin)["contract"],q.CONTRACT)
            path.write_text("{}")
            with self.assertRaisesRegex(ValueError,"checksum"):
                release.pinned_json(path,pin)
