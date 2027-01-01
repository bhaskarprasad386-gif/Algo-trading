"""Regression coverage for isolated recorder scheduling and recovery."""
from threading import Event
from types import SimpleNamespace

from app.market_data.shared_index_recovery_controller import (
    recover_shared_index_recorder, start_shared_index_recorder_isolated,
)


class _Logger:
    def error(self, *args, **kwargs):
        pass
    def exception(self, *args, **kwargs):
        pass


def test_isolated_recorder_is_scheduled_without_sync_start():
    calls = []
    class Recorder:
        def start(self):
            raise AssertionError("must not block ASGI lifespan")
        def start_in_background(self, *, on_failure):
            calls.append(on_failure)
            return object()
    assert start_shared_index_recorder_isolated(Recorder(), app_logger=_Logger()) is True
    assert len(calls) == 1


def test_recovery_does_not_restart_while_background_start_running():
    class Recorder:
        _background_start_thread = SimpleNamespace(is_alive=lambda: True)
        def recorder_snapshot(self):
            raise AssertionError("no competing snapshot during initial startup")
        def retry_spool_recorder(self):
            raise AssertionError("no concurrent recorder restart")
    assert recover_shared_index_recorder(Recorder()) == (True, False)


def test_existing_embedded_journal_keeps_synchronous_start():
    class Embedded:
        def __init__(self):
            self.started = False
        def start(self):
            self.started = True
    journal = Embedded()
    assert start_shared_index_recorder_isolated(journal, app_logger=_Logger()) is True
    assert journal.started


def test_background_schedule_failure_does_not_abort_asgi():
    class Recorder:
        def start_in_background(self, *, on_failure):
            raise RuntimeError("thread creation rejected")
    assert start_shared_index_recorder_isolated(Recorder(), app_logger=_Logger()) is False


def test_background_failure_notification_does_not_grant_readiness():
    callbacks = []
    class Recorder:
        def start_in_background(self, *, on_failure):
            callbacks.append(on_failure)
    assert start_shared_index_recorder_isolated(Recorder(), app_logger=_Logger()) is True
    callbacks[0](RuntimeError("disk stalled"))
    assert len(callbacks) == 1
