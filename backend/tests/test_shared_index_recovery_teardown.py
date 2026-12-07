"""Exercise the actual lifespan recovery loop with deterministic owner failures.

Extract just the loop to avoid importing the application lifespan (which would
configure real broker clients and databases). All mutations are recorded by a
single fake serialized lifecycle owner; sleeps are virtual.
"""
import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
import unittest

from app.market_data.shared_index_recovery_health import lane_local_recovery_eligible
from unittest.mock import Mock


MAIN = Path(__file__).resolve().parents[1] / "app" / "main.py"


class RecoveryTeardownTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, initial, *, stop_failures=0, iterations=2, rows=({"token": "1"},), retained=True, recorder_states=None, local_results=None):
        runner = Mock()
        runner.health_snapshot.return_value = initial
        runner.instrument_rows_snapshot.return_value = rows
        runner.instrument_master.download.return_value = rows
        calls = []
        delays = []
        owner = Mock()
        remaining = stop_failures
        locals_iter = iter(local_results or ())

        async def run(function, **kwargs):
            nonlocal remaining
            if function is runner.stop:
                calls.append("stop")
                # The first OFF fences the runner, but keeps its owners alive.
                runner.health_snapshot.return_value = {
                    "enabled": False,
                    "lifecycle": {"options_active": True},
                    "consumer_hub": {"enabled": True},
                }
                if remaining:
                    if not retained:
                        runner.health_snapshot.return_value = {"enabled": False}
                    remaining -= 1
                    raise TimeoutError("old owner did not drain")
                runner.health_snapshot.return_value = {"enabled": False}
            elif function is runner.recover_event_transport_lanes:
                calls.append(("lane-recover", kwargs["lanes"]))
                result = next(locals_iter)
                if result["status"] == "RECOVERED":
                    runner.health_snapshot.return_value = {"enabled": True}
                return result
            elif function is runner.start:
                calls.append("start")
                self.assertEqual(kwargs["instrument_rows"], rows)
                runner.health_snapshot.return_value = {"enabled": True}
                return {"enabled": True}
            else:
                self.fail("unexpected lifecycle operation")

        async def close(function):
            self.assertIs(function, runner.stop)
            calls.append("close")

        async def blocking(function, **kwargs):
            if function is runner.instrument_master.download:
                calls.append("download")
            return function()

        async def sleep(seconds):
            delays.append(seconds)
            if len(delays) >= iterations:
                raise asyncio.CancelledError

        owner.run = run
        owner.close = close
        source = ast.parse(MAIN.read_text(encoding="utf-8"))
        loop = next(node for node in source.body if isinstance(node, ast.AsyncFunctionDef)
                    and node.name == "_shared_index_market_data_recovery_loop")
        recorder_iterator = iter(recorder_states or ())
        async def recover_recorder(_function, _journal):
            return next(recorder_iterator)

        namespace = {
            "asyncio": SimpleNamespace(CancelledError=asyncio.CancelledError, sleep=sleep),
            "shared_index_market_data_runner": runner,
            "shared_index_lifecycle_worker": owner,
            "shared_index_observation_journal": object() if recorder_states else None,
            "_recover_shared_index_recorder": lambda _journal: None,
            "_await_owned_recovery_step": recover_recorder,
            "app_logger": Mock(),
            "run_blocking_daemon": blocking,
            "degraded_event_transport_lanes": lambda transport: transport.get("degraded", {}),
            "lane_local_recovery_eligible": lane_local_recovery_eligible,
        }
        exec(compile(ast.Module(body=[loop], type_ignores=[]), str(MAIN), "exec"), namespace)
        with self.assertRaises(asyncio.CancelledError):
            await namespace[loop.name]()
        return calls, delays

    async def test_failed_off_retried_before_on(self):
        calls, delays = await self.exercise(
            {"enabled": True, "event_transport": {"degraded": {"options": "OVERFLOW"}}},
            stop_failures=1,
        )
        self.assertEqual(calls, ["stop", "stop", "start", "close"])
        self.assertEqual(delays, [5.0, 5.0])

    async def test_failed_off_flag_survives_snapshot_with_no_visible_owners(self):
        calls, _ = await self.exercise(
            {"enabled": True, "event_transport": {"degraded": {"options": "OVERFLOW"}}},
            stop_failures=1, retained=False,
        )
        self.assertEqual(calls, ["stop", "stop", "start", "close"])

    async def test_existing_retained_off_reconciles_without_master_download(self):
        calls, _ = await self.exercise(
            {"enabled": False, "lifecycle": {"spot_active": True},
             "consumer_hub": {"enabled": True, "consumers": {"iv": {"worker_alive": True}}}},
            iterations=1,
        )
        self.assertEqual(calls, ["stop", "start", "close"])

    async def test_repeated_stop_timeout_stays_fenced_and_backs_off(self):
        calls, delays = await self.exercise(
            {"enabled": True, "event_transport": {"degraded": {"options": "OVERFLOW"}}},
            stop_failures=10, iterations=5,
        )
        self.assertEqual(calls, ["stop"] * 5 + ["close"])
        self.assertEqual(delays, [5.0, 10.0, 20.0, 40.0, 60.0])

    async def test_storage_fault_stops_once_and_does_not_churn_broker_sessions(self):
        calls, delays = await self.exercise(
            {"enabled": True}, iterations=3,
            recorder_states=[(True, False), (True, False), (True, True)],
        )
        self.assertEqual(calls, ["stop", "start", "close"])
        self.assertEqual(delays, [5.0, 10.0, 15.0])

    async def test_isolated_stall_retries_only_affected_lane_without_off(self):
        calls, delays = await self.exercise(
            {"enabled": True, "event_transport": {"degraded": {"options": "DEGRADED_HANDLER_STALL"}}},
            iterations=3,
            local_results=[{"status": "PENDING"}, {"status": "PENDING"}, {"status": "RECOVERED"}],
        )
        self.assertEqual(calls, [("lane-recover", ("options",))] * 3 + ["close"])
        self.assertEqual(delays, [5.0, 10.0, 5.0])

    async def test_shared_admission_failure_still_requires_global_reset(self):
        calls, delays = await self.exercise(
            {"enabled": True, "state": {"durable_admission_failed": True},
             "event_transport": {"degraded": {"options": "DEGRADED_HANDLER"}}},
            iterations=1,
        )
        self.assertEqual(calls, ["stop", "start", "close"])
        self.assertEqual(delays, [5.0])

    async def test_healthy_runner_not_restarted(self):
        calls, _ = await self.exercise({"enabled": True}, iterations=1)
        self.assertEqual(calls, ["close"])

    async def test_cold_start_does_not_do_unnecessary_off(self):
        calls, _ = await self.exercise({"enabled": False, "consumer_hub": {"enabled": False}}, iterations=1)
        self.assertEqual(calls, ["download", "start", "close"])

    async def test_no_start_without_last_good_rows(self):
        calls, _ = await self.exercise(
            {"enabled": False, "lifecycle": {"options_active": True}}, rows=(), iterations=1,
        )
        self.assertEqual(calls, ["stop", "close"])


if __name__ == "__main__":
    unittest.main()
