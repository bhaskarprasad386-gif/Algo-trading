"""Primary fan-out must not wait for registry/recovery/diagnostic locks."""
from queue import Empty, Full
from threading import Event, Thread
from time import monotonic, sleep, time_ns
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.primary_live_projection import PrimaryLiveProjection
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub, _PrimaryDeliveryQueue
from app.market_data.shared_index_event_transport import SharedIndexEventTransport


def _wait(predicate, timeout=2):
    until = monotonic() + timeout
    while monotonic() < until:
        if predicate():
            return True
        sleep(.005)
    return predicate()


class _State:
    def retain_instruments(self, _keys):
        pass

    def on_record(self, _record):
        return True


def _record(n):
    return MarketDataRecord(instrument=InstrumentKey("NSE", "NSE", "NIFTY"),
                            symbol="NIFTY", instrument_type=InstrumentType.INDEX,
                            timestamp_ns=time_ns(), ltp=100.+n, underlying="NIFTY",
                            provider_session_id="test:3:0:1")


class PrimaryConsumerHubIsolationTests(TestCase):

    def test_real_projection_continues_during_blocked_registration(self):
        hub = SharedIndexConsumerHub()
        healthy, newcomer, control, durable = [], [], [], []
        hub.register("healthy", healthy.append, primary_live=True, capacity=128)
        hub.start()
        primary = PrimaryLiveProjection(
            _State, lambda row, _: (control.append(row.ltp), hub.publish(row.ltp, primary_live=True)))
        row = _record(0)
        primary.configure(1, (SimpleNamespace(key=row.instrument, symbol=row.symbol,
                                             underlying=row.underlying, instrument_type="index",
                                             expiry=None, strike=None, option_type=None),))
        primary.start()
        transport = SharedIndexEventTransport(
            lambda event: durable.append(event.record.ltp) or True,
            capacity_per_lane=128, partitions_per_lane=1, keyed_dispatch=True,
            on_live_ingress=lambda event: primary.offer(event.record, event.owner_generation))
        transport.start()
        entered, release = Event(), Event()
        errors = []
        original_start = Thread.start

        def blocked_start(thread):
            if thread.name == "shared-index-consumer-newcomer":
                entered.set()
                release.wait(5)
            return original_start(thread)

        def register():
            try:
                hub.register("newcomer", newcomer.append, primary_live=True)
            except BaseException as exc:
                errors.append(exc)

        registration = Thread(target=register, daemon=True)
        try:
            with patch.object(Thread, "start", blocked_start):
                registration.start()
                self.assertTrue(entered.wait(2))
                for n in range(60):
                    transport.enqueue_result(_record(n), owner_generation=1)
                self.assertTrue(_wait(lambda: len(healthy) == len(control) == len(durable) == 60),
                                "registry lock blocked projection or healthy scanner")
                self.assertTrue(primary.ready())
                self.assertEqual(healthy, [100.+n for n in range(60)])
                self.assertEqual(newcomer, [])
                release.set()
                registration.join(2)
            self.assertEqual(errors, [])
            transport.enqueue_result(_record(60), owner_generation=1)
            self.assertTrue(_wait(lambda: newcomer == [160.] and len(healthy) == 61))
        finally:
            release.set()
            registration.join(2)
            self.assertTrue(transport.stop(timeout=2))
            self.assertTrue(primary.stop(timeout=2))
            self.assertTrue(hub.stop(timeout=2))

    def test_blocked_primary_recovery_rejects_only_recovering_consumer(self):
        hub = SharedIndexConsumerHub()
        attempts, healthy, recovered = [], [], []
        entered, release = Event(), Event()

        def flaky(value):
            attempts.append(value)
            if len(attempts) == 1:
                raise RuntimeError("injected scanner failure")

        hub.register("flaky", flaky, primary_live=True)
        hub.register("healthy", healthy.append, primary_live=True)
        hub.start()
        original_start = Thread.start

        def blocked_start(thread):
            if thread.name == "shared-index-consumer-flaky":
                entered.set()
                release.wait(5)
            return original_start(thread)

        worker = Thread(target=lambda: recovered.append(hub.recover("flaky")), daemon=True)
        try:
            self.assertTrue(hub.publish(1, primary_live=True)["flaky"])
            self.assertTrue(_wait(lambda: hub._consumers["flaky"].failed
                                  and not hub._consumers["flaky"].thread.is_alive()))
            with patch.object(Thread, "start", blocked_start):
                worker.start()
                self.assertTrue(entered.wait(2))
                # Do not accept a new event before recovery thread starts.
                self.assertEqual(hub.publish(2, primary_live=True), {"flaky": False, "healthy": True})
                self.assertTrue(_wait(lambda: healthy == [1, 2]))
                release.set()
                worker.join(2)
            self.assertEqual(recovered, [True])
            self.assertTrue(hub.publish(3, primary_live=True)["flaky"])
            self.assertTrue(_wait(lambda: attempts == [1, 1, 3] and healthy == [1, 2, 3]))
        finally:
            release.set()
            worker.join(2)
            self.assertTrue(hub.stop(timeout=2))

    def test_blocked_legacy_queue_diagnostics_do_not_hold_registry_or_primary_gate(self):
        hub = SharedIndexConsumerHub()
        healthy, late = [], []
        entered, release = Event(), Event()
        hub.register("legacy", lambda _: None)
        hub.register("healthy", healthy.append, primary_live=True)
        hub.start()
        old_queue = hub._consumers["legacy"].queue
        original_qsize = old_queue.qsize

        def blocked_qsize():
            entered.set()
            release.wait(5)
            return original_qsize()

        snapshot = Thread(target=hub.snapshot, daemon=True)
        registration_done = Event()

        def register():
            hub.register("late", late.append, primary_live=True)
            registration_done.set()

        registration = Thread(target=register, daemon=True)
        try:
            with patch.object(old_queue, "qsize", blocked_qsize):
                snapshot.start()
                self.assertTrue(entered.wait(2))
                registration.start()
                self.assertTrue(registration_done.wait(2), "diagnostics held registry lock")
                self.assertEqual(hub.publish(1, primary_live=True), {"healthy": True, "late": True})
                self.assertTrue(_wait(lambda: healthy == late == [1]))
        finally:
            release.set()
            snapshot.join(2)
            registration.join(2)
            self.assertTrue(hub.stop(timeout=2))

    def test_primary_full_queue_preserves_fifo_retry_and_healthy_peer(self):
        hub = SharedIndexConsumerHub()
        entered, release = Event(), Event()
        slow, healthy = [], []

        def blocked(value):
            slow.append(value)
            if value == 1:
                entered.set()
                release.wait(5)

        hub.register("slow", blocked, primary_live=True, capacity=2)
        hub.register("healthy", healthy.append, primary_live=True)
        hub.start()
        try:
            self.assertTrue(hub.publish(1, primary_live=True)["slow"])
            self.assertTrue(entered.wait(2))
            for n in (2, 3):
                self.assertTrue(hub.publish(n, primary_live=True)["slow"])
            self.assertEqual(hub.publish(4, primary_live=True), {"slow": False, "healthy": True})
            self.assertTrue(_wait(lambda: healthy == [1, 2, 3, 4]))
            self.assertEqual(hub.snapshot()["consumers"]["slow"]["queue_depth"], 2)
            release.set()
            self.assertTrue(_wait(lambda: not hub._consumers["slow"].thread.is_alive()))
            self.assertTrue(hub.recover("slow"))
            self.assertTrue(_wait(lambda: slow == [1, 2, 3]))
            self.assertTrue(hub.publish(5, primary_live=True)["slow"])
            self.assertTrue(_wait(lambda: slow == [1, 2, 3, 5] and healthy == [1, 2, 3, 4, 5]))
        finally:
            release.set()
            self.assertTrue(hub.stop(timeout=2))

    def test_primary_retirement_cannot_resurrect_after_hub_restart(self):
        hub = SharedIndexConsumerHub()
        entered, release = Event(), Event()
        old, new, healthy = [], [], []

        def blocked(value):
            old.append(value)
            entered.set()
            release.wait(5)

        hub.register("retiring", blocked, primary_live=True)
        hub.register("healthy", healthy.append, primary_live=True)
        hub.start()
        try:
            hub.publish(1, primary_live=True)
            self.assertTrue(entered.wait(2))
            self.assertFalse(hub.unregister("retiring", timeout=0))
            self.assertEqual(hub.publish(2, primary_live=True), {"retiring": False, "healthy": True})
            release.set()
            self.assertTrue(hub.stop(timeout=2))
            self.assertEqual(hub.publish(3, primary_live=True), {})
            hub.start()
            self.assertEqual(hub.publish(4, primary_live=True), {"retiring": False, "healthy": True})
            self.assertTrue(hub.unregister("retiring"))
            hub.register("retiring", new.append, primary_live=True)
            hub.publish(5, primary_live=True)
            self.assertTrue(_wait(lambda: new == [5] and healthy == [1, 2, 4, 5]))
            self.assertEqual(old, [1])
        finally:
            release.set()
            self.assertTrue(hub.stop(timeout=2))


    def test_old_primary_callback_cannot_veto_peer_restart_or_gain_second_worker(self):
        hub = SharedIndexConsumerHub()
        entered, release = Event(), Event()
        old, healthy = [], []

        def blocked(value):
            old.append(value)
            if value == 1:
                entered.set()
                release.wait(5)

        hub.register("old", blocked, primary_live=True)
        hub.register("healthy", healthy.append, primary_live=True)
        hub.start()
        try:
            hub.publish(1, primary_live=True)
            self.assertTrue(entered.wait(2))
            owner = hub._consumers["old"].thread
            self.assertFalse(hub.stop(timeout=.15, drain=True))
            self.assertTrue(_wait(lambda: not hub._consumers["healthy"].thread.is_alive()))
            hub.start()
            self.assertIs(hub._consumers["old"].thread, owner)
            self.assertFalse(hub.recover("old"))
            self.assertEqual(hub.publish(2, primary_live=True), {"old": False, "healthy": True})
            self.assertTrue(_wait(lambda: healthy == [1, 2]))
            self.assertEqual(hub.snapshot()["consumers"]["old"]["status"], "FAILED")
            release.set()
            self.assertTrue(_wait(lambda: not owner.is_alive()))
            self.assertTrue(hub.recover("old"))
            self.assertIsNot(hub._consumers["old"].thread, owner)
            self.assertTrue(hub.publish(3, primary_live=True)["old"])
            self.assertTrue(_wait(lambda: old == [1, 3] and healthy == [1, 2, 3]))
        finally:
            release.set()
            self.assertTrue(hub.stop(timeout=2))

    def test_stop_fences_primary_before_blocked_legacy_retry_drain(self):
        hub = SharedIndexConsumerHub()
        hub.register("primary", lambda _: None, primary_live=True)
        hub.register("legacy", lambda _: None)
        hub.start()
        stopped = []
        stop = Thread(target=lambda: stopped.append(hub.stop(timeout=2, drain=False)), daemon=True)
        with hub._consumers["legacy"].retry_lock:
            stop.start()
            self.assertTrue(_wait(lambda: hub._primary_targets == ()))
            self.assertEqual(hub.publish(1, primary_live=True), {})
            self.assertTrue(stop.is_alive())
        stop.join(3)
        self.assertEqual(stopped, [True])


class PrimaryDeliveryQueueTests(TestCase):
    def test_capacity_tokens_are_exact_and_reusable_under_concurrent_publishers(self):
        queue = _PrimaryDeliveryQueue(64)
        accepted = []

        def publish(worker):
            for i in range(200):
                item = (worker, i)
                try:
                    queue.put_nowait(item)
                except Full:
                    pass
                else:
                    accepted.append(item)

        workers = [Thread(target=publish, args=(i,)) for i in range(8)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(2)
        self.assertEqual(queue.qsize(), 64)
        self.assertEqual(len(accepted), 64)
        items = [queue.get_nowait() for _ in range(64)]
        self.assertCountEqual(items, accepted)
        with self.assertRaises(Empty):
            queue.get_nowait()
        self.assertEqual(queue.qsize(), 0)
        for n in range(64):
            queue.put_nowait(n)
        with self.assertRaises(Full):
            queue.put_nowait(64)
        self.assertEqual([queue.get_nowait() for _ in range(64)], list(range(64)))
        self.assertTrue(queue.empty())

    def test_failed_put_returns_capacity_token(self):
        queue = _PrimaryDeliveryQueue(1)
        broken = SimpleNamespace(put_nowait=lambda _: (_ for _ in ()).throw(RuntimeError("fault")))
        with patch.object(queue, "_items", broken):
            with self.assertRaises(RuntimeError):
                queue.put_nowait("failed")
        self.assertEqual(queue.qsize(), 0)
        queue.put_nowait("accepted")
        self.assertEqual(queue.get_nowait(), "accepted")
