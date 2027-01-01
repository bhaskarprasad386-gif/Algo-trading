"""Fault injection at the actual projection and bounded consumer fan-out."""
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep, time_ns
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.primary_live_projection import (
    PrimaryLiveProjection, configure_primary_and_intelligence,
    offer_primary_and_intelligence, publish_primary_control_and_strategy,
)
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.market_data.market_intelligence_live import MarketIntelligenceLiveLane
from app.market_data.shared_index_event_transport import SharedIndexEventTransport


def _wait(predicate, timeout=2):
    until=monotonic()+timeout
    while monotonic()<until:
        if predicate():
            return True
        sleep(.005)
    return predicate()


def _record(n):
    return MarketDataRecord(instrument=InstrumentKey("NSE","NSE","NIFTY"),
                            symbol="NIFTY",instrument_type=InstrumentType.INDEX,
                            timestamp_ns=time_ns()+n,ltp=100.+n,underlying="NIFTY",
                            provider_session_id="feed:3:0:1")


def _descriptor(record):
    return SimpleNamespace(key=record.instrument,symbol=record.symbol,underlying=record.underlying,
                           instrument_type="index",expiry=None,strike=None,option_type=None)


class _State:
    def __init__(self):
        self.records=[]
    def retain_instruments(self,_keys):
        pass
    def on_record(self,record):
        self.records.append(record)
        return True


class _Intelligence:
    def __init__(self):
        self.error=None
    def configure(self,*args):
        pass
    def offer(self,*args):
        raise RuntimeError("derived worker unavailable")
    def fence(self,reason):
        if self.error is None:
            self.error=reason
    def available(self):
        return self.error is None


class PrimaryFaultIsolationTests(TestCase):
    def test_real_transport_and_projection_continue_control_after_intelligence_failure(self):
        intelligence=_Intelligence()
        control=[]
        strategy=[]
        lane=PrimaryLiveProjection(
            _State,lambda record,generation: publish_primary_control_and_strategy(
                record,generation,control=lambda record,_: control.append(record.ltp),
                strategy_ready=intelligence.available,
                publish=lambda record,**_: strategy.append(record.ltp)))
        configure_primary_and_intelligence(lane,intelligence,1,(_descriptor(_record(0)),))
        lane.start()
        transport=SharedIndexEventTransport(
            lambda event: True,capacity_per_lane=128,partitions_per_lane=1,keyed_dispatch=True,
            on_live_ingress=lambda event: offer_primary_and_intelligence(lane,intelligence,event))
        transport.start()
        try:
            transport.enqueue_result(_record(0),owner_generation=1)
            self.assertTrue(_wait(lambda:intelligence.error is not None))
            self.assertTrue(_wait(lambda:len(control)==1))
            strategy_at_fault=len(strategy)
            for n in range(1,41):
                transport.enqueue_result(_record(n),owner_generation=1)
            self.assertTrue(_wait(lambda:len(control)==41 and lane.snapshot()["processed"]==41))
            self.assertEqual(control,[100.+n for n in range(41)])
            self.assertEqual(len(strategy),strategy_at_fault)
            self.assertTrue(lane.ready())
            self.assertEqual(lane.snapshot()["processed"],41)
            self.assertEqual(intelligence.error,"INTELLIGENCE_INGRESS_ERROR")
            # An actual shared wire-integrity fault fences both domains.
            offer_primary_and_intelligence(lane,intelligence,SimpleNamespace(
                sequence_status="GAP",record=_record(42),owner_generation=1))
            self.assertFalse(lane.ready())
            self.assertEqual(lane.snapshot()["error"],"PRIMARY_PROVIDER_SEQUENCE_GAP")
        finally:
            self.assertTrue(transport.stop(timeout=2))
            self.assertTrue(lane.stop(timeout=2))

    def test_derived_roster_configuration_failure_does_not_fence_primary(self):
        lane=PrimaryLiveProjection(_State,lambda *_:None)
        intelligence=_Intelligence()
        with patch.object(intelligence,"configure",side_effect=RuntimeError("derived roster failed")):
            configure_primary_and_intelligence(lane,intelligence,1,(_descriptor(_record(0)),))
        self.assertEqual(intelligence.error,"INTELLIGENCE_ROSTER_UNAVAILABLE")
        self.assertIsNone(lane.snapshot()["error"])
        lane.start()
        try:
            self.assertTrue(lane.offer(_record(0),1))
            self.assertTrue(_wait(lane.ready))
        finally:
            self.assertTrue(lane.stop(timeout=2))


class ConsumerFaultIsolationTests(TestCase):
    def test_primary_consumer_thread_start_failure_does_not_veto_peer_start(self):
        hub=SharedIndexConsumerHub()
        healthy=[]
        hub.register("failed-scanner",lambda _:None,primary_live=True)
        hub.register("healthy-scanner",healthy.append,primary_live=True)
        original=Thread.start
        def start(thread):
            if thread.name.endswith("failed-scanner"):
                raise RuntimeError("thread quota exceeded")
            return original(thread)
        try:
            with patch.object(Thread,"start",start):
                hub.start()
            self.assertEqual(hub.publish(1,primary_live=True),
                             {"failed-scanner":False,"healthy-scanner":True})
            self.assertTrue(_wait(lambda:healthy==[1]))
            sample=hub.snapshot()["consumers"]
            self.assertEqual(sample["failed-scanner"]["status"],"FAILED")
            self.assertIn("thread quota exceeded",sample["failed-scanner"]["last_error"])
            self.assertTrue(hub.recover("failed-scanner"))
            self.assertTrue(hub.publish(2,primary_live=True)["failed-scanner"])
        finally:
            self.assertTrue(hub.stop(timeout=2))

    def test_unexpected_queue_exception_and_callback_exit_remain_local(self):
        hub=SharedIndexConsumerHub()
        healthy=[]
        def exit_callback(_):
            raise SystemExit("scanner exited")
        hub.register("queue-fault",lambda _:None,primary_live=True)
        hub.register("callback-exit",exit_callback,primary_live=True)
        hub.register("healthy",healthy.append,primary_live=True)
        hub.start()
        try:
            with patch.object(hub._consumers["queue-fault"].queue,"put_nowait",
                              side_effect=RuntimeError("queue scheduler fault")):
                result=hub.publish(1,primary_live=True)
            self.assertEqual(result,{"queue-fault":False,"callback-exit":True,"healthy":True})
            self.assertTrue(_wait(lambda:hub.snapshot()["consumers"]["callback-exit"]["status"]=="FAILED"))
            self.assertTrue(_wait(lambda:healthy==[1]))
            self.assertTrue(hub.snapshot()["consumers"]["callback-exit"]["retry_pending"])
            self.assertEqual(hub.publish(2,primary_live=True),
                             {"queue-fault":False,"callback-exit":False,"healthy":True})
            self.assertTrue(_wait(lambda:healthy==[1,2]))
        finally:
            self.assertTrue(hub.stop(timeout=2))

    def test_slow_consumer_overflow_does_not_block_peer(self):
        hub=SharedIndexConsumerHub()
        entered,release=Event(),Event()
        healthy=[]
        def slow(_):
            entered.set()
            release.wait(5)
        hub.register("blocked",slow,capacity=1,primary_live=True)
        hub.register("healthy",healthy.append,capacity=32,primary_live=True)
        hub.start()
        try:
            hub.publish(0,primary_live=True)
            self.assertTrue(entered.wait(1))
            for n in range(1,16):
                hub.publish(n,primary_live=True)
            self.assertTrue(_wait(lambda:healthy==list(range(16))))
            self.assertEqual(hub.snapshot()["consumers"]["blocked"]["status"],"FAILED")
        finally:
            release.set()
            self.assertTrue(hub.stop(timeout=2))


class DerivedWorkerIsolationTests(TestCase):
    def test_real_intelligence_overflow_preserves_first_fault(self):
        with TemporaryDirectory() as directory:
            lane=MarketIntelligenceLiveLane(mailbox=Path(directory)/"frame.json",
                                            reference_directory=Path(directory),capacity=1)
            lane.configure(1,(_descriptor(_record(0)),))
            self.assertTrue(lane.offer(_record(0),1))
            self.assertFalse(lane.offer(_record(1),1))
            lane.fence("SHARED_INTELLIGENCE_NOT_ADMITTED")
            self.assertEqual(lane.snapshot()["error"],"INTELLIGENCE_QUEUE_OVERFLOW")
            self.assertFalse(lane.strategy_available())
            self.assertEqual(lane.read_frames(),())

    def test_partial_worker_start_can_be_retired_without_joining_unstarted_thread(self):
        with TemporaryDirectory() as directory:
            lane=MarketIntelligenceLiveLane(mailbox=Path(directory)/"frame.json",
                                            reference_directory=Path(directory))
            original=Thread.start
            def start(thread):
                if thread.name=="market-intelligence-mailbox":
                    raise RuntimeError("thread creation failed")
                return original(thread)
            with patch.object(Thread,"start",start):
                with self.assertRaisesRegex(RuntimeError,"thread creation failed"):
                    lane.start()
            self.assertFalse(lane.strategy_available())
            self.assertTrue(lane.stop(timeout=2))

    def test_strategy_availability_does_not_wait_for_diagnostic_lock(self):
        with TemporaryDirectory() as directory:
            lane=MarketIntelligenceLiveLane(mailbox=Path(directory)/"frame.json",
                                            reference_directory=Path(directory))
            with patch.object(lane,"_run",side_effect=lambda:lane._stop.wait(5)):
                lane.start()
                result=[]
                done=Event()
                def check():
                    result.append(lane.strategy_available())
                    done.set()
                worker=Thread(target=check)
                try:
                    with lane._lock:
                        worker.start()
                        self.assertTrue(done.wait(1),"availability waited on diagnostic lock")
                        self.assertEqual(result,[True])
                finally:
                    worker.join(2)
                    self.assertTrue(lane.stop(timeout=2))
