"""Exercise real lifecycle locking and failure state, without touching live files."""
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep, time_ns
from unittest import TestCase
from unittest.mock import Mock, patch

from app.market_data.shared_index_recorder_process import (
    SharedIndexRecorderProcess, _recorder_child, _send,
)
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_recovery_controller import (
    recover_shared_index_recorder, start_shared_index_recorder_isolated,
)
from app.market_data.shared_index_spool_recorder import SpoolRecorderError


def _stalled_child(_pipe, *_args):
    # A real spawn that never publishes READY; bounded parent startup must
    # fence and retire it rather than interpreting process existence as ready.
    sleep(30)


def _stalled_stage_child(pipe, *_args):
    _send(pipe, ("startup_stage", "SCAN_RECEIVE_IDENTITIES"))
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

    def test_control_plane_scheduler_then_real_timeout_then_same_owner_recovery(self):
        with TemporaryDirectory() as directory:
            proc = SharedIndexRecorderProcess(
                directory + "/journal.sqlite3", spool_path=directory + "/journal.spool",
                live_only=True, startup_timeout_seconds=2,
                spool_checkpoint_interval_seconds=.25, _child_target=_stalled_stage_child,
            )
            try:
                self.assertTrue(start_shared_index_recorder_isolated(proc, app_logger=Mock()))
                worker = proc._background_start_thread
                self.assertIsNotNone(worker)
                self.assertFalse(proc.recorder_snapshot()["running"])
                with self.assertRaises(SpoolRecorderError):
                    proc.submit_admission(MarketDataRecord(
                        InstrumentKey("NSE", "NSE", "NIFTY"), "NIFTY",
                        InstrumentType.INDEX, time_ns(), ltp=100., underlying="NIFTY"))
                worker.join(5)
                self.assertFalse(worker.is_alive())
                failed = proc.recorder_snapshot()
                self.assertTrue(failed["failed"])
                self.assertIsNone(failed["process_pid"])
                self.assertEqual(failed["last_fence_evidence"]["startup_stage"],
                                 "SCAN_RECEIVE_IDENTITIES")
                proc._child_target = _recorder_child
                self.assertEqual(recover_shared_index_recorder(proc), (False, True))
                ready = proc.recorder_snapshot()
                self.assertTrue(ready["running"])
                self.assertEqual(ready["startup_stage"], "READY")
                self.assertEqual(ready["process_generation"], failed["process_generation"]+1)
                row = MarketDataRecord(InstrumentKey("NSE", "NSE", "NIFTY"), "NIFTY",
                                       InstrumentType.INDEX, time_ns(), ltp=101., underlying="NIFTY")
                self.assertTrue(proc.admit(row))
                deadline = monotonic()+5
                while monotonic() < deadline and proc.recorder_snapshot()["sqlite_committed"] != 1:
                    sleep(.02)
                self.assertEqual(proc.recorder_snapshot()["sqlite_committed"], 1)
                self.assertEqual(proc.recorder_snapshot()["ipc_acked"], 1)
            finally:
                if proc.recorder_snapshot()["failed"]:
                    with self.assertRaises(SpoolRecorderError):
                        proc.close()
                else:
                    proc.close()
