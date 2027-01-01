"""Live transport must not acquire the derived intelligence frame lock."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep, time_ns
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.market_intelligence_live import MarketIntelligenceLiveLane
from app.market_data.primary_live_projection import (
    PrimaryLiveProjection, configure_primary_and_intelligence, offer_primary_and_intelligence,
)
from app.market_data.shared_index_event_transport import SharedIndexEventTransport


def _wait(predicate, timeout=2):
    end = monotonic() + timeout
    while monotonic() < end:
        if predicate():
            return True
        sleep(.005)
    return predicate()


def _record(kind, sequence):
    exchange = "NSE" if kind is InstrumentType.INDEX else "NFO"
    return MarketDataRecord(
        instrument=InstrumentKey(exchange, exchange, kind.value),
        symbol="NIFTY-" + kind.value, instrument_type=kind, underlying="NIFTY",
        timestamp_ns=time_ns(), ltp=100. + sequence,
        provider_session_id="test:3:0:1",
        provider_sequence_number=None if kind is InstrumentType.INDEX else sequence,
        strike=100. if kind is InstrumentType.OPTION else None,
        option_type=OptionType.CALL if kind is InstrumentType.OPTION else None,
    )


def _descriptor(row):
    return SimpleNamespace(
        key=row.instrument, symbol=row.symbol, underlying=row.underlying,
        instrument_type=row.instrument_type.value, expiry=row.expiry,
        strike=row.strike, option_type=getattr(row.option_type, "value", row.option_type),
    )


class _State:
    def retain_instruments(self, _keys):
        pass

    def on_record(self, _row):
        return True


def _frame(roster, stamp):
    return {"generation": roster.generation, "roster_revision": roster.revision,
            "as_of_ns": stamp, "symbols": {}}


class IntelligenceIngressLockTests(TestCase):
    def _lane(self, directory, capacity=128):
        return MarketIntelligenceLiveLane(mailbox=Path(directory)/"frame.json",
                                          reference_directory=Path(directory), capacity=capacity)

    def test_all_three_transport_lanes_continue_while_derived_frame_lock_held(self):
        kinds = (InstrumentType.INDEX, InstrumentType.FUTURE, InstrumentType.OPTION)
        roster = tuple(_descriptor(_record(kind, 1)) for kind in kinds)
        with TemporaryDirectory() as directory:
            intelligence = self._lane(directory, capacity=12)
            projected, durable, outcomes, errors = [], [], [], []
            primary = PrimaryLiveProjection(_State, lambda record, _: projected.append(record))
            configure_primary_and_intelligence(primary, intelligence, 1, roster)
            primary.start()
            # Block derived consumption independently from the frame lock
            # to exercise deterministic overflow as well as healthy enqueue.
            transport = SharedIndexEventTransport(
                lambda event: durable.append(event.record) or True,
                capacity_per_lane=128, partitions_per_lane=1, keyed_dispatch=True,
                on_live_ingress=lambda event: offer_primary_and_intelligence(primary, intelligence, event),
            )
            transport.start()
            done = Event()

            def produce():
                try:
                    for sequence in range(1, 21):
                        for kind in kinds:
                            outcomes.append(transport.enqueue_result(_record(kind, sequence), owner_generation=1))
                except Exception as exc:
                    errors.append(exc)
                finally:
                    done.set()

            producer = Thread(target=produce, daemon=True)
            try:
                with intelligence._lock:
                    producer.start()
                    self.assertTrue(done.wait(2), "derived frame lock stalled broker ingress")
                    self.assertTrue(_wait(lambda: len(projected) == len(durable) == 60))
                    self.assertTrue(primary.ready())
                    self.assertEqual(intelligence._queue.qsize(), 12)
                    self.assertTrue(intelligence._fenced)
                    # Both raw and historical transport continue before the
                    # diagnostic/native-IV/frame lock has been released.
                    self.assertEqual(len(outcomes), 60)
                    self.assertEqual(errors, [])
                    for kind in kinds[1:]:
                        self.assertEqual([r.provider_sequence_number for r in projected
                                          if r.instrument_type == kind], list(range(1, 21)))
                self.assertEqual(intelligence.snapshot()["error"], "INTELLIGENCE_QUEUE_OVERFLOW")
                self.assertEqual(intelligence.read_frames(), ())
                self.assertFalse(intelligence.strategy_available())
            finally:
                producer.join(2)
                self.assertTrue(transport.stop(timeout=2))
                self.assertTrue(primary.stop(timeout=2))

    def test_roster_rotation_and_fence_do_not_wait_for_frame_lock(self):
        with TemporaryDirectory() as directory:
            lane = self._lane(directory)
            primary = PrimaryLiveProjection(_State, lambda *_: None)
            descriptors = (_descriptor(_record(InstrumentType.INDEX, 1)),)
            configure_primary_and_intelligence(primary, lane, 1, descriptors)
            old = lane._roster
            lane._history.append(_frame(old, 1))
            done, errors = Event(), []

            def rotate_and_fence():
                try:
                    configure_primary_and_intelligence(primary, lane, 2, descriptors)
                    self.assertTrue(lane.offer(_record(InstrumentType.INDEX, 2), 2))
                    lane.fence("INTELLIGENCE_WORKER_ERROR:Injected")
                    lane.fence("SECONDARY")
                except BaseException as exc:
                    errors.append(exc)
                finally:
                    done.set()

            worker = Thread(target=rotate_and_fence, daemon=True)
            with lane._lock:
                worker.start()
                self.assertTrue(done.wait(2), "roster/fence waited for derived frame lock")
                self.assertEqual(lane._roster.generation, 2)
                self.assertIsNone(primary.error)
                self.assertFalse(lane.strategy_available())
            worker.join(2)
            self.assertEqual(errors, [])
            self.assertEqual(lane.snapshot()["error"], "INTELLIGENCE_WORKER_ERROR:Injected")
            self.assertEqual(lane.read_frames(), ())
            self.assertIsNone(lane.snapshot()["latest_as_of_ns"])

    def test_revision_filters_old_frames_even_after_same_generation_a_b_a(self):
        with TemporaryDirectory() as directory:
            lane = self._lane(directory)
            a = (_descriptor(_record(InstrumentType.INDEX, 1)),)
            b = a + (_descriptor(_record(InstrumentType.FUTURE, 1)),)
            lane.configure(1, a)
            old = lane._roster
            lane._history.append(_frame(old, 1))
            self.assertEqual(lane.read_frames(), (_frame(old, 1),))
            lane.configure(1, a)
            self.assertIs(lane._roster, old)
            lane.configure(1, b)
            self.assertEqual(lane.read_frames(), ())
            lane.configure(1, a)
            self.assertNotEqual(lane._roster.revision, old.revision)
            self.assertEqual(lane.read_frames(), ())
            # A late publisher of the old generation cannot make its
            # frame visible after a roster revision changes.
            lane._history.append(_frame(old, 2))
            new = lane._roster
            lane._history.append(_frame(new, 3))
            self.assertEqual(lane.read_frames(), (_frame(new, 3),))
            self.assertEqual(lane.snapshot()["latest_as_of_ns"], 3)

    def test_frame_copy_revalidates_after_concurrent_rotation_or_fence(self):
        for action in ("rotate", "fence"):
            with self.subTest(action=action), TemporaryDirectory() as directory:
                lane = self._lane(directory)
                descriptors = (_descriptor(_record(InstrumentType.INDEX, 1)),)
                lane.configure(1, descriptors)
                lane._history.append(_frame(lane._roster, 1))
                entered, release = Event(), Event()
                result = []

                def slow_copy(frames):
                    entered.set()
                    release.wait(5)
                    return frames

                with patch("app.market_data.market_intelligence_live.deepcopy", side_effect=slow_copy):
                    worker = Thread(target=lambda: result.append(lane.read_frames()), daemon=True)
                    worker.start()
                    try:
                        self.assertTrue(entered.wait(2))
                        if action == "rotate":
                            lane.configure(2, descriptors)
                        else:
                            lane.fence("INJECTED")
                    finally:
                        release.set()
                        worker.join(2)
                self.assertEqual(result, [()])

    def test_native_capture_same_key_uses_current_roster_not_old_timestamp(self):
        with TemporaryDirectory() as directory:
            lane = self._lane(directory)
            d = SimpleNamespace(key=InstrumentKey("NFO", "NFO", "1"), underlying="NIFTY",
                                expiry="2027-01-05", strike=100.0, option_type="CE",
                                instrument_type="option")
            sample = time_ns()

            def row(captured):
                return SimpleNamespace(token="1", underlying=d.underlying, expiry=d.expiry,
                                       strike=d.strike, option_type=d.option_type,
                                       iv_timestamp_ns=captured, source_timestamp_ns=captured,
                                       sampled_at_ns=captured, iv_input="BROKER_NATIVE",
                                       iv_source="ANGEL_ONE", iv=12.0)

            lane.configure(1, (d,))
            self.assertTrue(lane.offer_native_iv([row(sample)], 1, sampled_ns=sample))
            old = lane._roster
            lane.configure(2, (d,))
            self.assertTrue(lane.offer_native_iv([row(sample-1)], 2, sampled_ns=sample))
            self.assertEqual(len(lane._native_inbox), 1)
            value = next(iter(lane._native_inbox.values()))
            self.assertIs(value[0], lane._roster)
            self.assertIsNot(value[0], old)
            self.assertEqual(value[1], sample-1)

    def test_mailbox_never_replaces_with_revision_retired_during_temp_write(self):
        with TemporaryDirectory() as directory:
            lane = self._lane(directory)
            descriptors = (_descriptor(_record(InstrumentType.INDEX, 1)),)
            lane.configure(1, descriptors)
            lane._history.append(_frame(lane._roster, 1))
            entered, release = Event(), Event()
            replacements = []
            original_write, original_replace = Path.write_bytes, os.replace

            def slow_write(path, payload):
                if json.loads(payload)["frames"]:
                    entered.set()
                    release.wait(5)
                return original_write(path, payload)

            def capture_replace(source, target):
                replacements.append(json.loads(Path(source).read_bytes()))
                return original_replace(source, target)

            with patch.object(Path, "write_bytes", slow_write), patch(
                    "app.market_data.market_intelligence_live.os.replace", side_effect=capture_replace):
                worker = Thread(target=lane._run_mailbox, daemon=True)
                worker.start()
                try:
                    self.assertTrue(entered.wait(2))
                    lane.configure(2, descriptors)
                    release.set()
                    self.assertTrue(_wait(lambda: bool(replacements)))
                    self.assertEqual(replacements, [{"frames": []}])
                finally:
                    release.set()
                    lane._stop.set()
                    worker.join(2)
                    self.assertFalse(worker.is_alive())

    def test_native_sampler_lock_cannot_delay_frame_reader_or_raw_admission(self):
        with TemporaryDirectory() as directory:
            lane = self._lane(directory)
            row = _record(InstrumentType.INDEX, 1)
            lane.configure(1, (_descriptor(row),))
            frame = _frame(lane._roster, 1)
            lane._history.append(frame)
            result, done = [], Event()

            def read_and_offer():
                result.append(lane.read_frames())
                result.append(lane.offer(row, 1))
                done.set()

            worker = Thread(target=read_and_offer, daemon=True)
            with lane._native_lock:
                worker.start()
                self.assertTrue(done.wait(2), "native sampler stalled frame reader or raw offer")
                self.assertEqual(result, [(frame,), True])
            worker.join(2)
