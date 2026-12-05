from __future__ import annotations

import math
import time
from threading import Event, Thread

import pytest

from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal


def test_concurrent_journal_close_drains_shared_resources_once(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(str(tmp_path / "concurrent-close.sqlite3"))
    entered = Event()
    release = Event()
    second_attempted = Event()
    original_close = journal.ingestor.close
    calls = []
    errors = []

    def blocked_close(*, timeout):
        calls.append(timeout)
        entered.set()
        assert release.wait(2.0)
        return original_close(timeout=timeout)

    monkeypatch.setattr(journal.ingestor, "close", blocked_close)

    def close_one():
        try:
            journal.close(timeout=3.0)
        except Exception as exc:
            errors.append(exc)

    first = Thread(target=close_one)
    second = Thread(target=lambda: (second_attempted.set(), close_one()))
    first.start()
    assert entered.wait(1.0)
    second.start()
    assert second_attempted.wait(1.0)
    # The second caller must serialize behind the first close operation.
    assert len(calls) == 1
    release.set()
    first.join(timeout=3.0)
    second.join(timeout=3.0)

    assert not first.is_alive()
    assert not second.is_alive()
    assert errors == []
    assert len(calls) == 1
    assert journal._closed is True


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True, "1"])
def test_journal_close_rejects_non_finite_or_non_positive_timeout(tmp_path, timeout):
    journal = SharedIndexObservationJournal(str(tmp_path / f"invalid-timeout-{str(timeout)}.sqlite3"))
    with pytest.raises(ValueError, match="finite positive"):
        journal.close(timeout=timeout)
    # The invalid request must not partially transition the journal.
    assert journal._closing is False
    journal.close(timeout=3.0)
