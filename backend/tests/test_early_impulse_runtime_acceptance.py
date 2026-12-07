"""Fail-closed contracts for the read-only scanner acceptance probe."""
import json
from copy import deepcopy
from unittest import TestCase

from app.scanner.early_impulse_clock import ROLE_CLOCK_COUNTERS, ROLES
from app.scanner.early_impulse_runtime_acceptance import (
    CHANNEL, LANE, PATHS, check_progress, page_errors, sample_errors, verify_push, _loopback_url,
)

NOW = 1_800_000_000_000


def fixture(mode="open"):
    opened = mode == "open"
    windows = {str(h): ({"ready":True, "coverage_seconds":h, "samples":h*2, "span_seconds":h}
                        if opened else {"ready":False, "coverage_seconds":0, "samples":0})
               for h in (30, 60, 180)}
    status = {"strategy":"EARLY_IMPULSE_PRO", "scanner_active":opened, "feed_connected":opened,
              "order_routing_enabled":False, "iv_scanner_dependency":False, "signal_count":0,
              "time_windows":windows, "primary_window_seconds":None, "age_policy":"INFORMATION_ONLY",
              "calculation_window_kind":"OBSERVATION_COUNT", "available_quote_count":3 if opened else 0, "current_evaluation":None}
    page = {"schema":"early-impulse-page-v1", "generated_at_ms":NOW, "status":status,
            "history":{"signals":[], "signal_count":0, "capacity":300, "scanner_only":True,
                       "order_routing_enabled":False}}
    runner = {"aligned_history_size":120 if opened else 0, "core_frame_ready":opened,
              "fresh_quote_count":0, "available_quote_count":3 if opened else 0, "time_windows":windows,
              "age_policy":"INFORMATION_ONLY", "calculation_window_kind":"OBSERVATION_COUNT",
              "aligned_evaluations":100 if opened else 0, "last_result":{"score":80} if opened else None,
              "feed_epoch":0, "consumer_generation":1}
    adapter = {"status":"RUNNING" if opened else "WAITING", "transport":"SHARED_INDEX_CONSUMER_HUB",
               "consumer":LANE, "owns_broker_websocket":False, "order_routing_enabled":False,
               "runner":runner, "provider_session_fence":{"changes_total":0,"rejections_total":0,"exhaustions_total":0},
               "role_clock_diagnostics":{role:{key:0 for key in ROLE_CLOCK_COUNTERS} for role in ROLES},
               "local_feed":{"consumers":{LANE:{"status":"RUNNING" if opened else "STOPPED",
                  "worker_alive":opened, "queue_depth":1, "queue_capacity":256, "processed":100, "errors":0, "rejected":0, "recoveries":0}}}}
    return dict(zip(PATHS, [{"status":"ok"}, {"market_session":mode.upper(), "live_orders":"OFF"},
                            {"initialized":True, "owner":"SharedIndexMarketDataRunner",
                             "universe":["NIFTY","BANKNIFTY"], "live_orders":"OFF",
                             "feed":{"socket_groups":3 if opened else 0, "max_socket_sessions":3,
                                     "connected_groups":["3:0","3:1","3:2"] if opened else [],
                                     "disconnected_groups":[], "ticks_received":100, "delivery_errors":0,
                                     "required_socket_groups":["3:0","3:1","3:2"] if opened else [],
                                     "missing_socket_groups":[], "routing_assignments_current":True,
                                     "broker_session_accounting":{"occupied_upper_bound":3 if opened else 0,
                                          "capacity_guard":"ACTIVE_PLUS_CONNECTING_PLUS_RETIRED_LE_MAX"}}},
                            {**status, "adapter":adapter}, page]))


class SocketFixture:
    def __init__(self, *frames):
        self.frames = iter([{"type":"connected", "available_pages":[CHANNEL]}, *frames])
        self.requests = []

    def settimeout(self, sec):
        assert sec > 0

    def recv(self):
        return json.dumps(next(self.frames))

    def send(self, raw):
        self.requests.append(json.loads(raw))


def frame(seq, event="PATCH", data=None):
    return {"type":"page_update", "page":CHANNEL, "sequence":seq, "event":event,
            "data": fixture()[PATHS[-1]] if data is None else data}


class RuntimeAcceptanceTests(TestCase):
    def test_open_and_closed_contracts(self):
        for mode in ("open", "closed"):
            errors, summary = sample_errors(fixture(mode), now_ms=NOW, mode=mode)
            self.assertEqual(errors, [])
            self.assertEqual(summary["all_windows_mature"], mode == "open")

    def test_role_clock_diagnostics_are_strict_and_safe_to_report(self):
        x=fixture()
        spot=x[PATHS[3]]["adapter"]["role_clock_diagnostics"]["spot"]
        spot.update(records=3, fresh=2, exchange_lag=1, source_lag_at_ingress=1,
                    session_changes_on_invalid_source=1)
        errors, summary=sample_errors(x,now_ms=NOW,mode="open")
        self.assertEqual(errors,[])
        self.assertEqual(summary["role_clock_diagnostics"]["spot"]["source_lag_at_ingress"],1)
        spot["records"]=4
        self.assertIn("ROLE_CLOCK_DIAGNOSTICS_SCHEMA",sample_errors(x,now_ms=NOW,mode="open")[0])

    def test_topology_order_iv_lane_and_history_fail_closed(self):
        x = fixture()
        x[PATHS[1]]["live_orders"] = "ON"
        x[PATHS[2]]["feed"]["socket_groups"] = 4
        x[PATHS[3]]["adapter"]["owns_broker_websocket"] = True
        x[PATHS[3]]["adapter"]["runner"]["aligned_history_size"] = 2000
        x[PATHS[3]]["adapter"]["local_feed"]["consumers"][LANE]["worker_alive"] = False
        x[PATHS[-1]]["status"]["iv_scanner_dependency"] = True
        x[PATHS[-1]]["history"]["capacity"] = 301
        errors, _ = sample_errors(x, now_ms=NOW, mode="open")
        self.assertTrue({"LIVE_ORDER_SAFETY","SHARED_OWNER_OR_SOCKET_TOPOLOGY","OPEN_SOCKET_GROUPS",
                         "BROKER_SESSION_OCCUPANCY","EARLY_IMPULSE_ISOLATION","SCANNER_HISTORY_BOUND","OPEN_SCANNER_OR_LANE_NOT_READY",
                         "PAGE_ISOLATION","PAGE_HISTORY_BOUNDS"}.issubset(errors))

    def test_time_window_and_staleness_and_closed_retirement(self):
        x = fixture()[PATHS[-1]]
        x["generated_at_ms"] = NOW-5000
        x["status"]["time_windows"]["30"]["span_seconds"] = 29
        x["status"]["time_windows"]["30"]["ready"] = False
        x["status"]["current_evaluation"] = {"score":90, "grade":"A", "direction":"BUY", "eligible":True}
        self.assertEqual(set(page_errors(x, NOW, "open")),
                         {"PAGE_STALE_OR_FUTURE"})
        self.assertIn("CLOSED_PAGE_NOT_RETIRED", page_errors(x,NOW,"closed"))
        x["status"]["time_windows"]["30"]["ready"] = True
        self.assertIn("PAGE_WINDOW_SPAN", page_errors(x,NOW,"open"))

    def test_progress_and_generation(self):
        _, sample = sample_errors(fixture(), now_ms=NOW, mode="open")
        good = [sample, {**sample,"ticks_received":120,"processed":120,"calculation_evaluations":120}]
        self.assertEqual(check_progress(good,"open"), [])
        bad = [sample, {**sample,"feed_epoch":1,"errors":1,"calculation_ready":False}]
        self.assertEqual(set(check_progress(bad,"open")),
                         {"RUNNER_GENERATION_CHANGED","NEW_CONSUMER_ERRORS_OR_RESET",
                          "NO_CONTINUOUS_COUNTER_PROGRESS","INSUFFICIENT_CALCULATED_OBSERVATIONS"})

    def test_retiring_session_and_new_lane_rejections_do_not_pass(self):
        x = fixture()
        x[PATHS[2]]["feed"]["broker_session_accounting"]["occupied_upper_bound"] = 4
        errors, sample = sample_errors(x, now_ms=NOW, mode="open")
        self.assertIn("BROKER_SESSION_OCCUPANCY", errors)
        self.assertIn("COUNTER_CHANGED:lane_rejected",
                      check_progress([sample, {**sample,"ticks_received":120,"processed":120,"calculation_evaluations":120,
                                               "lane_rejected":1}], "open"))

    def test_provider_session_transition_and_rejections_are_visible_to_probe(self):
        x = fixture()
        _, sample = sample_errors(x, now_ms=NOW, mode="open")
        faults = check_progress([sample, {**sample,"ticks_received":120,"processed":120,"calculation_evaluations":120,
                                           "provider_session_changes":1,"provider_session_rejections":1}], "open")
        self.assertIn("COUNTER_CHANGED:provider_session_changes", faults)
        self.assertIn("COUNTER_CHANGED:provider_session_rejections", faults)
        del x[PATHS[3]]["adapter"]["provider_session_fence"]
        self.assertIn("PROVIDER_SESSION_FENCE_SCHEMA",sample_errors(x,now_ms=NOW,mode="open")[0])

    def test_malformed_window_yields_fault_not_exception(self):
        x = fixture()[PATHS[-1]]
        x["status"]["time_windows"]["30"]["samples"] = None
        self.assertIn("PAGE_WINDOW_SCHEMA", page_errors(x, NOW, "open"))

    def test_actual_patch_and_resync_with_intervening_updates(self):
        ws = SocketFixture(frame(10,"SNAPSHOT"), frame(10,"SNAPSHOT"),
                           {"type":"heartbeat"}, frame(11), frame(12), frame(13,"SNAPSHOT"))
        result = verify_push(ws,"open",now_ms=lambda:NOW)
        self.assertEqual(result, {"initial_sequence":10,"patch_sequence":11,"resync_sequence":13})
        self.assertEqual(ws.requests,[{"action":"subscribe","page":CHANNEL},{"action":"resync","page":CHANNEL}])

    def test_gap_rewind_unavailable_and_invalid_intermediate_snapshot(self):
        for frames in [
            (frame(10,"SNAPSHOT"),frame(12)),
            (frame(10,"SNAPSHOT"),frame(11),frame(10,"SNAPSHOT")),
            (frame(10,"SNAPSHOT"),frame(11),frame(12,"SNAPSHOT",{"snapshot_status":"UNAVAILABLE"})),
            (frame(10,"SNAPSHOT"),frame(11,"SNAPSHOT",{}),frame(12),frame(12,"SNAPSHOT")),
            (frame(10),frame(10,"SNAPSHOT")),
        ]:
            with self.subTest(events=frames), self.assertRaises(ValueError):
                verify_push(SocketFixture(*frames),"open",now_ms=lambda:NOW)

    def test_untrusted_transport_destinations_rejected(self):
        for value in ("https://localhost:8000","http://example.com","http://127.0.0.1@evil.test",
                      "http://localhost:99999","http://127.0.0.1/path"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                _loopback_url(value)
        self.assertEqual(_loopback_url("http://127.0.0.1:8000/"),"http://127.0.0.1:8000")
