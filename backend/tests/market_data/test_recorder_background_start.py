"""Exercise real lifecycle locking and failure state, without touching live files."""
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import sleep
from unittest import TestCase
from unittest.mock import patch

from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
from app.market_data.shared_index_spool_recorder import SpoolRecorderError


def _stalled_child(_pipe, *_args):
    # A real spawn that never publishes READY; bounded parent startup must
    # fence and retire it rather than interpreting process existence as ready.
    sleep(30)


class RecorderBackgroundStartupTests(TestCase):
    def build(self, path):
        return SharedIndexRecorderProcess(path + "/journal.sqlite3",
                                          spool_path=path + "/journal.spool",
                                          live_only=True)

    def test_duplicate_scheduler_does_not_wait_for_held_lifecycle_lock(self):
        with TemporaryDirectory() as path:
            proc = self.build(path)
            entered, release, returned = Event(), Event(), Event()
            observed = []

            def slow_start(_deadline):
                # This runs under the REAL lifecycle lock in proc.start().
                entered.set()
                release.wait(5)

            def schedule_again():
                observed.append(proc.start_in_background())
                returned.set()

            with patch.object(proc, "_start_locked", side_effect=slow_start):
                worker = proc.start_in_background()
                caller = Thread(target=schedule_again, daemon=True)
                try:
                    self.assertTrue(entered.wait(2))
                    caller.start()
                    self.assertTrue(returned.wait(1), "scheduler waited for storage startup")
                    self.assertIs(observed[0], worker)
                    self.assertFalse(proc.recorder_snapshot()["running"])
                finally:
                    release.set()
                    worker.join(2)
                    if caller.ident is not None:
                        caller.join(2)
                self.assertFalse(worker.is_alive())

    def test_early_background_error_is_fenced_and_recoverable(self):
        with TemporaryDirectory() as path:
            proc = self.build(path)
            failures = []
            with patch.object(proc, "_start_locked", side_effect=RuntimeError("simulated pre-spawn failure")):
                worker = proc.start_in_background(on_failure=failures.append)
                worker.join(2)
            self.assertFalse(worker.is_alive())
            self.assertEqual([str(exc) for exc in failures], ["simulated pre-spawn failure"])
            status = proc.recorder_snapshot()
            self.assertTrue(status["failed"])
            self.assertFalse(status["running"])
            with self.assertRaises(SpoolRecorderError):
                proc.start_in_background()

    def test_thread_creation_failure_is_not_a_silent_unstarted_owner(self):
        with TemporaryDirectory() as path:
            proc = self.build(path)
            with patch("app.market_data.shared_index_recorder_process.Thread",
                       side_effect=RuntimeError("thread quota")):
                with self.assertRaisesRegex(RuntimeError, "thread quota"):
                    proc.start_in_background()
            state = proc.recorder_snapshot()
            self.assertTrue(state["failed"])
            self.assertFalse(state["running"])
            self.assertIn("thread quota", state["error"])

    def test_closed_recorder_cannot_schedule_new_child(self):
        with TemporaryDirectory() as path:
            proc = self.build(path)
            proc.close()
            with self.assertRaisesRegex(RuntimeError, "closing or closed"):
                proc.start_in_background()

    def test_spawned_unready_owner_times_out_and_retires(self):
        with TemporaryDirectory() as path:
            proc = SharedIndexRecorderProcess(
                path + "/journal.sqlite3", spool_path=path + "/journal.spool",
                live_only=True, startup_timeout_seconds=2,
                _child_target=_stalled_child,
            )
            errors = []
            worker = proc.start_in_background(on_failure=errors.append)
            try:
                worker.join(5)
                self.assertFalse(worker.is_alive())
                status = proc.recorder_snapshot()
                self.assertTrue(status["failed"])
                self.assertFalse(status["running"])
                self.assertIsNone(status["process_pid"])
                self.assertIsNone(proc._io)
                self.assertEqual(len(errors), 1)
                self.assertIn("startup deadline", str(errors[0]))
            finally:
                with self.assertRaises(SpoolRecorderError):
                    proc.close()
