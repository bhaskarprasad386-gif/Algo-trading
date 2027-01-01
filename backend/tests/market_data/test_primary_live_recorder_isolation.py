"""Real transport fault injection, plus recovery-owner concurrency tests.

No broker, production database, replay, or secondary socket is opened.
"""
import asyncio
from tempfile import TemporaryDirectory
from time import monotonic, sleep, time_ns
from threading import Event
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import Mock

from app.core.daemon_worker import run_owned_blocking
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_event_transport import SharedIndexEventTransport, TransportAdmission
from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
from app.market_data.shared_index_recovery_controller import run_shared_index_recovery_loop


def _record(kind, sequence):
    exchange = "NSE" if kind is InstrumentType.INDEX else "NFO"
    return MarketDataRecord(
        instrument=InstrumentKey(exchange, exchange, kind.value),
        symbol="NIFTY-" + kind.value, instrument_type=kind, underlying="NIFTY",
        timestamp_ns=time_ns(), ltp=100.,
        provider_session_id="test:3:0:1",
        provider_sequence_number=None if kind is InstrumentType.INDEX else sequence,
        strike=100. if kind is InstrumentType.OPTION else None,
        option_type=OptionType.CALL if kind is InstrumentType.OPTION else None,
    )


def _wait(predicate, timeout=2):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(.005)
    return predicate()


class PrimaryIngressFaultTests(TestCase):
    def test_all_three_ingress_lanes_continue_when_durable_handler_fences(self):
        # Real recorder's submission check denies admission until READY.
        # Real event workers receive that error and fence their history lanes.
        with TemporaryDirectory() as path:
            journal = SharedIndexRecorderProcess(path+"/journal.sqlite3",
                                                 spool_path=path+"/journal.spool",
                                                 live_only=True)
            primary = []
            acknowledgements = []

            def durable_handler(event):
                ticket = journal.submit_admission(event.record)
                acknowledgements.append(ticket.result())

            transport = SharedIndexEventTransport(
                durable_handler, capacity_per_lane=16, partitions_per_lane=1, keyed_dispatch=True,
                on_live_ingress=lambda event: primary.append(event),
            )
            transport.start()
            kinds = (InstrumentType.INDEX, InstrumentType.FUTURE, InstrumentType.OPTION)
            lanes = ("spot", "futures", "options")
            try:
                for kind in kinds:
                    self.assertIs(transport.enqueue_result(_record(kind, 1)), TransportAdmission.ACCEPTED)
                self.assertTrue(_wait(lambda: all(
                    transport.snapshot()["lanes"][name]["status"] == "DEGRADED_HANDLER"
                    for name in lanes)))
                generations = {name: transport.snapshot()["lanes"][name]["lane_generation"] for name in lanes}

                for sequence in range(2, 21):
                    for kind in kinds:
                        self.assertIs(transport.enqueue_result(_record(kind, sequence)),
                                      TransportAdmission.LANE_FENCED)
                self.assertEqual(len(primary), 60)
                self.assertEqual(acknowledgements, [])
                for kind in kinds[1:]:
                    self.assertEqual([event.record.provider_sequence_number for event in primary
                                      if event.record.instrument_type is kind], list(range(1,21)))
                for name in lanes:
                    lane = transport.snapshot()["lanes"][name]
                    self.assertEqual(lane["lane_generation"], generations[name])
                    self.assertEqual(lane["handler_failure_rejected"], 19)
            finally:
                self.assertTrue(transport.stop(timeout=2.0))
                journal.close()


class IndependentRecoveryTests(IsolatedAsyncioTestCase):
    async def test_live_cold_start_and_polls_continue_during_owned_recorder_recovery(self):
        entered, release, finished = Event(), Event(), Event()
        calls = []
        journal = SimpleNamespace(supports_independent_live_start=True)

        def recorder_snapshot():
            return {"enabled": True, "failed": True, "running": False}

        def retry():
            calls.append("recorder-retry")
            entered.set()
            try:
                release.wait(5)
                return False
            finally:
                finished.set()

        journal.recorder_snapshot = recorder_snapshot
        journal.retry_spool_recorder = retry

        class Runner:
            primary_live_enabled = True
            enabled = False
            instrument_master = SimpleNamespace(download=lambda: [{"token": "1"}])

            def health_snapshot(self):
                calls.append("health")
                return {"enabled": self.enabled, "lifecycle": {},
                        "consumer_hub": {}, "event_transport": {}, "state": {}}

            def start(self, **kwargs):
                self.enabled = True
                calls.append("broker-start")
                return {"enabled": True}

            def stop(self):
                calls.append("broker-stop")

        class Lifecycle:
            async def run(self, function, **kwargs):
                return function(**kwargs)

            async def close(self, function, **kwargs):
                function()

        async def blocking(function, **kwargs):
            return function()

        polls = 0
        async def poll(_seconds):
            nonlocal polls
            polls += 1
            # Yield to the actual owned recorder worker. Do not release it
            # until three independent feed health polls have taken place.
            for _ in range(200):
                if entered.is_set():
                    break
                await asyncio.sleep(.005)
            if polls == 3:
                self.assertTrue(entered.is_set())
                self.assertFalse(finished.is_set())
                self.assertEqual(calls.count("broker-start"), 1)
                self.assertEqual(calls.count("recorder-retry"), 1)
                self.assertEqual(calls.count("broker-stop"), 0)
                self.assertEqual(calls.count("health"), 3)
                release.set()
                raise asyncio.CancelledError

        try:
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(run_shared_index_recovery_loop(
                    Runner(), Lifecycle(), journal, app_logger=Mock(),
                    owned_recovery_step=run_owned_blocking,
                    run_blocking_daemon=blocking, sleep=poll,
                ), timeout=6)
            self.assertTrue(finished.is_set())
            self.assertEqual(calls.count("broker-stop"), 1)  # controlled shutdown only
        finally:
            release.set()
