"""Opt-in startup must not block its caller or misreport durability."""
from threading import Event

from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess


def test_background_start_does_not_wait_for_slow_recorder(tmp_path, monkeypatch):
    proc = SharedIndexRecorderProcess(str(tmp_path / "journal.sqlite3"),
                                      spool_path=str(tmp_path / "journal.spool"))
    entered, release = Event(), Event()
    def slow_start():
        entered.set()
        assert release.wait(2)
    monkeypatch.setattr(proc, "start", slow_start)
    try:
        worker = proc.start_in_background()
        assert entered.wait(1)
        assert worker.is_alive()
        assert proc.start_in_background() is worker
    finally:
        release.set()
        worker.join(timeout=2)
    assert not worker.is_alive()


def test_background_start_reports_failure_without_fake_ready(tmp_path, monkeypatch):
    proc = SharedIndexRecorderProcess(str(tmp_path / "journal.sqlite3"),
                                      spool_path=str(tmp_path / "journal.spool"))
    notified = Event()
    failures = []
    def broken_start():
        raise RuntimeError("simulated historical stall")
    monkeypatch.setattr(proc, "start", broken_start)
    def on_failure(exc):
        failures.append(str(exc))
        notified.set()
    worker = proc.start_in_background(on_failure=on_failure)
    assert notified.wait(2)
    worker.join(timeout=2)
    assert failures == ["simulated historical stall"]
    assert not proc._ready.is_set()
