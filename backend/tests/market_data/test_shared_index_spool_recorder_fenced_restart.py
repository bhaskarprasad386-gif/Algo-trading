from __future__ import annotations

import os
import stat

import pytest

from app.market_data.shared_index_spool_recorder import (
    SharedIndexSpoolRecorder,
    SpoolRecorderError,
)


def test_recorder_restart_refuses_fenced_spool_after_compaction_directory_fsync_failure(
    tmp_path, monkeypatch
):
    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "fenced-restart.spool"),
        lambda _batch: (),
    )
    spool = recorder.spool
    first = spool.append({"id": "committed-prefix"})
    retained = spool.append({"id": "retained-tail"})
    assert first == 0

    original_fsync = os.fsync
    injected = False

    def fail_parent_directory_fsync(fd):
        nonlocal injected
        if stat.S_ISDIR(os.fstat(fd).st_mode) and not injected:
            injected = True
            raise OSError("injected parent directory fsync failure")
        return original_fsync(fd)

    monkeypatch.setattr(os, "fsync", fail_parent_directory_fsync)
    try:
        with pytest.raises(OSError, match="parent directory fsync failure"):
            spool.compact_prefix(retained)
    finally:
        monkeypatch.undo()

    assert injected is True
    assert spool.snapshot()["failed"] is True
    # Mirror the recorder's normal _run exception path after compaction raises.
    recorder._failed_error = "OSError: compaction directory durability is unknown"

    with pytest.raises(SpoolRecorderError, match="durable spool is fenced"):
        recorder.retry_after_failure()

    assert recorder.snapshot()["failed"] is True
    assert recorder.snapshot()["spool"]["failed"] is True
    recorder.close(timeout=2.0)
