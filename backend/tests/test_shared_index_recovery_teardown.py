"""Exercise the actual lifespan recovery loop with deterministic owner failures.

Exercise the common recovery controller without importing the ASGI application. All mutations are recorded by a
single fake serialized lifecycle owner; sleeps are virtual.
"""
import asyncio
import unittest

from app.market_data.shared_index_recovery_controller import run_shared_index_recovery_loop
from unittest.mock import Mock



class RecorderStartupIsolationTests(unittest.TestCase):
    def test_timeout_keeps_same_journal_for_recovery(self):
        from app.market_data.shared_index_recovery_controller import start_shared_index_recorder_isolated
        from app.market_data.shared_index_spool_recorder import SpoolRecorderError
        journal, logger = Mock(), Mock()
        journal.start.side_effect = SpoolRecorderError("durable recorder startup deadline exceeded")
        self.assertFalse(start_shared_index_recorder_isolated(journal, app_logger=logger))
        journal.start.assert_called_once_with()
        logger.exception.assert_called_once()
        # No fallback journal, implicit retry, or replacement socket is created.

    def test_ready_journal_returns_true(self):
        from app.market_data.shared_index_recovery_controller import start_shared_index_recorder_isolated
        journal, logger = Mock(), Mock()
        self.assertTrue(start_shared_index_recorder_isolated(journal, app_logger=logger))
        journal.start.assert_called_once_with()
        logger.exception.assert_not_called()

    def test_unrelated_startup_exception_is_not_hidden(self):
        from app.market_data.shared_index_recovery_controller import start_shared_index_recorder_isolated
        journal, logger = Mock(), Mock()
        journal.start.side_effect = ValueError("invalid journal configuration")
        with self.assertRaisesRegex(ValueError, "invalid journal configuration"):
            start_shared_index_recorder_isolated(journal, app_logger=logger)
        logger.exception.assert_not_called()


class RecorderRecoveryOwnershipTests(unittest.TestCase):
    def test_failed_startup_recovers_same_owner_before_unfencing(self):
        from app.market_data.shared_index_recovery_controller import recover_shared_index_recorder
        journal = Mock()
        journal.recorder_snapshot.side_effect = [
            {"enabled": True, "failed": True, "running": False},
            {"enabled": True, "failed": False, "running": True},
        ]
        journal.retry_spool_recorder.return_value = True
        self.assertEqual(recover_shared_index_recorder(journal), (False, True))
        journal.retry_spool_recorder.assert_called_once_with()
        self.assertEqual(journal.recorder_snapshot.call_count, 2)

    def test_retry_claim_without_readiness_remains_fenced(self):
        from app.market_data.shared_index_recovery_controller import recover_shared_index_recorder
        journal = Mock()
        journal.recorder_snapshot.side_effect = [
            {"enabled": True, "failed": True, "running": False},
            {"enabled": True, "failed": False, "running": False},
        ]
        journal.retry_spool_recorder.return_value = True
        self.assertEqual(recover_shared_index_recorder(journal), (True, True))

    def test_failed_retry_remains_fenced(self):
        from app.market_data.shared_index_recovery_controller import recover_shared_index_recorder
        journal = Mock()
        journal.recorder_snapshot.side_effect = [
            {"enabled": True, "failed": True, "running": False},
            {"enabled": True, "failed": True, "running": False},
        ]
        journal.retry_spool_recorder.return_value = False
        self.assertEqual(recover_shared_index_recorder(journal), (True, False))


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
            elif function is runner.clear_durable_admission_fence:
                calls.append("clear-fence")
                return True
            elif function is runner.start:
                calls.append("start")
                self.assertEqual(kwargs["instrument_rows"], rows)
                runner.health_snapshot.return_value = {"enabled": True}
                return {"enabled": True}
            else:
                self.fail("unexpected lifecycle operation")

        async def close(function, *, timeout):
            self.assertEqual(timeout, 5.0)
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
        recorder_iterator = iter(recorder_states or ())
        async def recover_recorder(_function, _journal):
            return next(recorder_iterator)

        with self.assertRaises(asyncio.CancelledError):
            await run_shared_index_recovery_loop(
                runner, owner, object() if recorder_states else None,
                app_logger=Mock(), owned_recovery_step=recover_recorder,
                run_blocking_daemon=blocking, sleep=sleep,
                classify_lanes=lambda transport: transport.get("degraded", {}),
            )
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
            recorder_states=[(True, False), (True, False), (False, True)],
        )
        self.assertEqual(calls, ["clear-fence", "close"])
        self.assertEqual(delays, [5.0, 10.0, 5.0])

    async def test_isolated_stall_retries_only_affected_lane_without_off(self):
        calls, delays = await self.exercise(
            {"enabled": True, "event_transport": {"degraded": {"options": "DEGRADED_HANDLER_STALL"}}},
            iterations=3,
            local_results=[{"status": "PENDING"}, {"status": "PENDING"}, {"status": "RECOVERED"}],
        )
        self.assertEqual(calls, [("lane-recover", ("options",))] * 3 + ["close"])
        self.assertEqual(delays, [5.0, 10.0, 5.0])

    async def test_shared_admission_failure_without_recorder_retains_fence(self):
        calls, delays = await self.exercise(
            {"enabled": True, "state": {"durable_admission_failed": True},
             "event_transport": {"degraded": {"options": "DEGRADED_HANDLER"}}},
            iterations=1,
        )
        self.assertEqual(calls, ["close"])
        self.assertEqual(delays, [5.0])

    async def test_cold_start_waits_for_durable_recorder_recovery(self):
        # The ASGI lifespan may survive a child startup timeout, but the
        # recovery owner must not start a socket while admission is fenced.
        calls, delays = await self.exercise(
            {"enabled": False, "consumer_hub": {"enabled": False}},
            iterations=3,
            recorder_states=[(True, False), (True, False), (False, True)],
        )
        self.assertEqual(calls, ["download", "start", "close"])
        self.assertEqual(delays, [5.0, 10.0, 15.0])

    async def test_permanent_recorder_failure_does_not_start_broker(self):
        calls, delays = await self.exercise(
            {"enabled": False, "consumer_hub": {"enabled": False}},
            iterations=4,
            recorder_states=[(True, False)] * 4,
        )
        self.assertEqual(calls, ["close"])
        self.assertEqual(delays, [5.0, 10.0, 20.0, 40.0])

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
