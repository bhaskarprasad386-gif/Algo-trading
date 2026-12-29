"""Deterministic regression: slow recovery cursor I/O must not stall SQL progress."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
import unittest

from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SpoolRecorderError
from benchmarks.benchmark_shared_index_production_paced import record


def wait_for(predicate, timeout=5):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return
        sleep(.005)
    raise AssertionError("condition timed out")


class IndependentCheckpointTests(unittest.TestCase):
    def make_journal(self, root, segmented=False):
        path = str(Path(root) / "journal.sqlite3")
        return SharedIndexObservationJournal(
            path, spool_path=path + ".spool", spool_checkpoint_interval_seconds=.25,
            spool_segmented=segmented, external_replay_enabled=segmented,
            spool_segment_bytes=64 * 1024,
            _spool_exclusive_append=True, spool_append_batch_wait_seconds=0,
        )

    @staticmethod
    def append(journal, start, end):
        for first in range(start, end, 64):
            journal.admit_spool_batch(tuple(
                replace(record("spot", 0), provider_session_id="test",
                        provider_sequence_number=i)
                for i in range(first, min(first + 64, end))
            ))

    def test_slow_cursor_has_bounded_independent_sql_progress(self):
        for segmented in (False, True):
            with self.subTest(segmented=segmented), TemporaryDirectory() as root:
                journal = self.make_journal(root, segmented)
                recorder = journal._spool_recorder
                entered, release = Event(), Event()
                save = recorder._save_checkpoint

                def slow(offset):
                    if not entered.is_set():
                        entered.set()
                        if not release.wait(10):
                            raise RuntimeError("checkpoint test gate timed out")
                    save(offset)

                recorder._save_checkpoint = slow
                try:
                    self.append(journal, 1, 513)
                    journal.start()
                    self.assertTrue(entered.wait(5))
                    self.assertEqual(recorder._load_checkpoint(), 0)
                    self.append(journal, 513, 1153)
                    # Commit up to the existing 1023-frame recovery-debt
                    # limit while the first cursor fsync is intentionally blocked.
                    wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 1023)
                    wait_for(lambda: recorder.snapshot()["checkpoint_independent_bound_waits"] > 0)
                    snap = recorder.snapshot()
                    self.assertEqual(snap["checkpoint_dirty_frames"], 1023)
                    self.assertEqual(snap["checkpoint_offset"], 0)
                    self.assertEqual(snap["spool_appended"], 1152)
                    if segmented:
                        self.assertGreater(snap["spool"]["segments"], 1)
                        self.assertEqual(recorder.spool.start_offset, 0)
                    self.assertGreater(snap["checkpoint_independent_overlap_frames"], 0)
                    self.assertFalse(snap["failed"])
                    release.set()
                    wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 1152)
                    if segmented:
                        wait_for(lambda: recorder.spool.start_offset > 0)
                    events = journal.replay_all_arrivals_page(limit=2000)["events"]
                    self.assertEqual([e.payload["provider_sequence_number"] for e in events],
                                     list(range(1, 1153)))
                finally:
                    release.set()
                    journal.close()
                self.assertFalse(recorder._checkpoint_thread.is_alive())
                self.assertEqual(recorder._load_checkpoint(), recorder._cursor)

    def test_receive_ledger_fsync_does_not_lock_cached_ordered_sequence(self):
        with TemporaryDirectory() as root:
            ledger = SQLiteArrivalSequenceCoordinator(Path(root) / "journal.sqlite3")
            received, release, event_done = Event(), Event(), Event()
            errors, ordered, receive_ranges = [], [], []
            identity = {"source": "shared-index-receive-identity", "timeframe": "tick"}
            arrival = {"source": "shared-index-runner", "timeframe": "tick"}
            def stall_commit(sql):
                if sql == "COMMIT":
                    received.set()
                    release.wait(5)

            def reserve():
                try:
                    receive_ranges.append(ledger.reserve_range(**identity, count=64))
                except Exception as exc:
                    errors.append(exc)

            def commit():
                try:
                    ledger.run_serialized_batch(**arrival, count=64,
                        operation=lambda rows: ordered.extend(rows), reservation_block_size=4096)
                except Exception as exc:
                    errors.append(exc)
                finally:
                    event_done.set()

            receipt_worker = Thread(target=reserve)
            event_worker = Thread(target=commit)
            try:
                first = ledger.reserve_range(**identity, count=64)
                ledger.run_serialized_batch(**arrival, count=64,
                    operation=lambda rows: ordered.extend(rows), reservation_block_size=4096)
                # Trace fires inside SQLite on COMMIT while the receive
                # connection holds its transaction and its Python mutex.
                ledger._receive_connection.set_trace_callback(stall_commit)
                receipt_worker.start()
                self.assertTrue(received.wait(2))
                event_worker.start()
                self.assertTrue(event_done.wait(2), "cached ordered allocation waited for receive fsync")
                self.assertEqual(ordered, list(range(1, 129)))
                release.set()
                receipt_worker.join(5)
                self.assertFalse(errors)
                self.assertEqual(receive_ranges, [tuple(range(first[-1] + 1, first[-1] + 65))])
            finally:
                release.set()
                for worker in (receipt_worker, event_worker):
                    if worker.ident is not None:
                        worker.join(5)
                ledger.close()

    def test_slow_receive_prefetch_does_not_stall_materialization_or_ack(self):
        with TemporaryDirectory() as root:
            path = str(Path(root) / "journal.sqlite3")
            journal = SharedIndexObservationJournal(
                path, spool_path=path + ".spool", spool_checkpoint_interval_seconds=.25,
                _spool_exclusive_append=True, _spool_live_only=True)
            recorder = journal._spool_recorder
            ledger = journal._sequence_coordinator
            entered, release = Event(), Event()
            original = ledger.reserve_range

            def slow(**kwargs):
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("receive reservation test timed out")
                return original(**kwargs)
            try:
                # Burn unused IDs until the prefetch threshold is reached,
                # but retain enough already-durable IDs for the append group.
                recorder._reserve_receive_identities(3072)
                ledger.reserve_range = slow
                self.append(journal, 1, 129)
                journal.start()
                self.assertTrue(entered.wait(5))
                self.append(journal, 129, 641)
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 640)
                snap = recorder.snapshot()
                self.assertEqual(snap["spool_appended"], 640)
                self.assertTrue(snap["receive_identity_prefetch_inflight"])
                self.assertEqual(snap["identity_prefetch_started"], 1)
                self.assertEqual(snap["receive_identity_standby_ids"], 0)
                # Shutdown must retain ownership of the in-flight ledger
                # transaction instead of closing its connection underneath it.
                with self.assertRaises(TimeoutError):
                    journal.close(timeout=.1)
                self.assertIsNotNone(ledger._connection)
                release.set()
                journal.close()
                self.assertFalse(recorder._identity_prefetch_thread.is_alive())
            finally:
                release.set()
                journal.close()

    def test_uncertain_receive_prefetch_fences_and_burns_reserved_ids(self):
        with TemporaryDirectory() as root:
            path = str(Path(root) / "journal.sqlite3")
            journal = SharedIndexObservationJournal(
                path, spool_path=path + ".spool", spool_checkpoint_interval_seconds=.25,
                _spool_exclusive_append=True, _spool_live_only=True)
            recorder = journal._spool_recorder
            ledger = journal._sequence_coordinator
            original = ledger.reserve_range
            reserved = []

            def fail_after_commit(**kwargs):
                reserved.extend(original(**kwargs))
                raise OSError("uncertain receive range completion")
            try:
                recorder._reserve_receive_identities(3072)
                self.append(journal, 1, 65)
                ledger.reserve_range = fail_after_commit
                journal.start()
                wait_for(lambda: recorder.snapshot()["failed"] and not recorder.snapshot()["running"]
                         and not recorder.snapshot()["receive_identity_prefetch_inflight"])
                self.assertEqual(recorder.snapshot()["identity_prefetch_errors"], 1)
                self.assertEqual(len(reserved), 4096)
                with self.assertRaises(SpoolRecorderError):
                    self.append(journal, 65, 66)
                ledger.reserve_range = original
                self.assertTrue(journal.retry_spool_recorder())
                self.append(journal, 65, 66)
                wait_for(lambda: len(journal.replay_all_arrivals_page(limit=100)["events"]) == 65)
                # The reserved but uncertain standby range was never returned
                # to the append allocator. A later durable block is disjoint.
                wait_for(lambda: recorder.snapshot()["receive_identity_standby_ids"] == 4096)
                self.assertGreater(recorder._identity_standby[0], reserved[-1])
                events = journal.replay_all_arrivals_page(limit=100)["events"]
                self.assertEqual([e.payload["provider_sequence_number"] for e in events],
                                 list(range(1, 66)))
            finally:
                journal.close()

    def test_failed_cursor_fences_and_retry_is_idempotent(self):
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            entered, release = Event(), Event()
            save = recorder._save_checkpoint
            def fail(offset):
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("checkpoint test gate timed out")
                raise OSError("injected cursor fsync failure")
            recorder._save_checkpoint = fail
            try:
                self.append(journal, 1, 513)
                journal.start()
                self.assertTrue(entered.wait(5))
                self.append(journal, 513, 641)
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 640)
                release.set()
                wait_for(lambda: recorder.snapshot()["failed"] and not recorder.snapshot()["running"]
                         and not recorder._checkpoint_thread.is_alive())
                self.assertEqual(recorder._load_checkpoint(), 0)
                self.assertEqual(recorder.snapshot()["checkpoint_offset"], 0)
                with self.assertRaises(SpoolRecorderError):
                    self.append(journal, 641, 642)
                recorder._save_checkpoint = save
                self.assertTrue(journal.retry_spool_recorder())
                wait_for(lambda: recorder.snapshot()["sqlite_duplicates"] == 640)
                self.append(journal, 641, 642)
                events = lambda: journal.replay_all_arrivals_page(limit=1000)["events"]
                wait_for(lambda: len(events()) == 641)
                self.assertEqual([e.payload["provider_sequence_number"] for e in events()],
                                 list(range(1, 642)))
            finally:
                release.set()
                journal.close()


if __name__ == "__main__":
    unittest.main()
