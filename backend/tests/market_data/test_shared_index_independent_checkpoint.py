"""Deterministic regression: slow recovery cursor I/O must not stall SQL progress."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep
import unittest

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
