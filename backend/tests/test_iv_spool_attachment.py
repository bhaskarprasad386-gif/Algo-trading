"""Opt-in IV spool attachment safety tests."""
import sqlite3
from threading import Event, Lock, Thread
from unittest.mock import Mock
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import pytest

from app.scanner.iv_skew_flip.spool_attachment import prepare_attachment, IVSpoolAttachment


def test_refuses_unmigrated_destination(tmp_path):
    database = tmp_path / "app.db"
    with sqlite3.connect(database) as db:
        db.execute("CREATE TABLE iv_option_observations (id INTEGER)")
    with pytest.raises(RuntimeError, match="IV_NATIVE_SCHEMA_NOT_READY"):
        prepare_attachment(
            sampler=Mock(), session_factory=Mock(), database=database,
            spool_path=tmp_path / "spool.db",
        )
    assert not (tmp_path / "spool.db").exists()


def test_refuses_mismatched_destination_before_spool_creation(tmp_path):
    database = tmp_path / "intended.db"
    other = tmp_path / "actual.db"
    with sqlite3.connect(database) as db:
        db.execute(
            "CREATE TABLE iv_option_observations "
            "(token TEXT NOT NULL, source_timestamp_ns INTEGER NOT NULL, "
            "native_iv_capture_digest TEXT, iv_change_since_prev FLOAT, "
            "iv_interval_seconds FLOAT)"
        )
        db.execute(
            "CREATE UNIQUE INDEX uq_iv_option_observation_source "
            "ON iv_option_observations(token, source_timestamp_ns)"
        )
    engine = create_engine(f"sqlite:///{other}")
    try:
        with pytest.raises(RuntimeError, match="IV_SPOOL_DESTINATION_MISMATCH"):
            prepare_attachment(
                sampler=Mock(), session_factory=sessionmaker(bind=engine),
                database=database, spool_path=tmp_path / "spool.db",
            )
        assert not (tmp_path / "spool.db").exists()
    finally:
        engine.dispose()


def test_refuses_same_spool_and_destination(tmp_path):
    database = tmp_path / "app.db"
    with sqlite3.connect(database) as db:
        db.execute(
            "CREATE TABLE iv_option_observations "
            "(token TEXT NOT NULL, source_timestamp_ns INTEGER NOT NULL, "
            "native_iv_capture_digest TEXT, iv_change_since_prev FLOAT, "
            "iv_interval_seconds FLOAT)"
        )
        db.execute(
            "CREATE UNIQUE INDEX uq_iv_option_observation_source "
            "ON iv_option_observations(token, source_timestamp_ns)"
        )
    engine = create_engine(f"sqlite:///{database}")
    try:
        with pytest.raises(ValueError, match="IV_SPOOL_MUST_USE_SEPARATE_DATABASE"):
            prepare_attachment(
                sampler=Mock(), session_factory=sessionmaker(bind=engine),
                database=database, spool_path=database,
            )
    finally:
        engine.dispose()


def test_worker_failure_does_not_attach_sampler():
    sampler = Mock()
    pipeline = Mock()
    pipeline.start.side_effect = RuntimeError("failed")
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    with pytest.raises(RuntimeError, match="failed"):
        attachment.start()
    sampler.configure_durable_history.assert_not_called()


def test_attachment_failure_stops_worker():
    sampler = Mock()
    sampler.configure_durable_history.side_effect = RuntimeError("attach")
    pipeline = Mock()
    pipeline.stop.return_value = True
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    with pytest.raises(RuntimeError, match="attach"):
        attachment.start()
    pipeline.stop.assert_called_once()


def test_start_is_idempotent():
    sampler = Mock()
    pipeline = Mock()
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    attachment.start()
    attachment.start()
    pipeline.start.assert_called_once()
    sampler.configure_durable_history.assert_called_once()
    assert attachment.stop()


def test_repeated_stop_does_not_detach_pipeline_twice():
    sampler = Mock()
    pipeline = Mock()
    pipeline.stop.return_value = True
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    attachment.start()
    assert attachment.stop() is True
    assert attachment.stop() is True
    pipeline.stop.assert_called_once()
    sampler.detach_durable_history.assert_called_once_with(pipeline)


def test_cannot_stop_spool_while_sampler_is_running():
    sampler = Mock()
    release = Event()
    thread = Thread(target=release.wait, daemon=True)
    thread.start()
    sampler._thread = thread
    pipeline = Mock()
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    attachment.started = True
    try:
        with pytest.raises(RuntimeError, match="IV_SPOOL_SAMPLER_STILL_RUNNING"):
            attachment.stop()
        pipeline.stop.assert_not_called()
    finally:
        release.set()
        thread.join(timeout=2)


def test_stopped_sampler_allows_spool_shutdown():
    sampler = Mock()
    sampler._thread.is_alive.return_value = False
    pipeline = Mock()
    pipeline.stop.return_value = True
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    attachment.started = True
    assert attachment.stop()
    sampler.detach_durable_history.assert_called_once_with(pipeline)
    assert not attachment.started


def test_attach_requires_quiesced_sampler():
    release = Event()
    thread = Thread(target=release.wait, daemon=True)
    thread.start()
    sampler = Mock()
    sampler._thread = thread
    pipeline = Mock()
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    try:
        with pytest.raises(RuntimeError, match="IV_SPOOL_ATTACH_REQUIRES_STOPPED_SAMPLER"):
            attachment.start()
        pipeline.start.assert_not_called()
        sampler.configure_durable_history.assert_not_called()
    finally:
        release.set()
        thread.join(timeout=2)


def test_spool_requires_separate_directory(tmp_path):
    database = tmp_path / "app.db"
    with sqlite3.connect(database) as db:
        db.execute(
            "CREATE TABLE iv_option_observations "
            "(token TEXT NOT NULL, source_timestamp_ns INTEGER NOT NULL, "
            "native_iv_capture_digest TEXT, iv_change_since_prev FLOAT, "
            "iv_interval_seconds FLOAT)"
        )
        db.execute(
            "CREATE UNIQUE INDEX uq_iv_option_observation_source "
            "ON iv_option_observations(token, source_timestamp_ns)"
        )
    engine = create_engine(f"sqlite:///{database}")
    try:
        with pytest.raises(RuntimeError, match="IV_SPOOL_REQUIRES_ISOLATED_DIRECTORY"):
            prepare_attachment(
                sampler=Mock(), session_factory=sessionmaker(bind=engine),
                database=database, spool_path=tmp_path / "iv-spool.db",
            )
        assert not (tmp_path / "iv-spool.db").exists()
    finally:
        engine.dispose()


def test_sampler_setter_rejects_running_thread_and_reconfiguration():
    from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler

    sampler = object.__new__(IVOneSecondSampler)
    sampler._sample_lock = Lock()
    release = Event()
    thread = Thread(target=release.wait, daemon=True)
    thread.start()
    sampler._thread = thread
    first, second = object(), object()
    try:
        with pytest.raises(RuntimeError, match="IV_DURABLE_HISTORY_REQUIRES_STOPPED_SAMPLER"):
            sampler.configure_durable_history(first)
    finally:
        release.set()
        thread.join(timeout=2)
    sampler.configure_durable_history(first)
    sampler.configure_durable_history(first)
    with pytest.raises(RuntimeError, match="IV_DURABLE_HISTORY_ALREADY_CONFIGURED"):
        sampler.configure_durable_history(second)


def test_spool_directory_must_be_preprovisioned(tmp_path):
    database = tmp_path / "app.db"
    with sqlite3.connect(database) as db:
        db.execute(
            "CREATE TABLE iv_option_observations "
            "(token TEXT NOT NULL, source_timestamp_ns INTEGER NOT NULL, "
            "native_iv_capture_digest TEXT, iv_change_since_prev FLOAT, "
            "iv_interval_seconds FLOAT)"
        )
        db.execute(
            "CREATE UNIQUE INDEX uq_iv_option_observation_source "
            "ON iv_option_observations(token, source_timestamp_ns)"
        )
    engine = create_engine(f"sqlite:///{database}")
    missing = tmp_path / "isolated" / "iv-spool.db"
    try:
        with pytest.raises(RuntimeError, match="IV_SPOOL_DIRECTORY_MISSING"):
            prepare_attachment(
                sampler=Mock(), session_factory=sessionmaker(bind=engine),
                database=database, spool_path=missing,
            )
        assert not missing.parent.exists()
    finally:
        engine.dispose()


def test_spool_refuses_missing_unique_identity_index(tmp_path):
    database = tmp_path / "app.db"
    with sqlite3.connect(database) as db:
        db.execute(
            "CREATE TABLE iv_option_observations "
            "(token TEXT, source_timestamp_ns INTEGER, "
            "native_iv_capture_digest TEXT, iv_change_since_prev FLOAT, "
            "iv_interval_seconds FLOAT)"
        )
    engine = create_engine(f"sqlite:///{database}")
    spool_dir = tmp_path / "spool"
    spool_dir.mkdir()
    try:
        with pytest.raises(RuntimeError, match="IV_SPOOL_SOURCE_UNIQUE_INDEX_MISSING"):
            prepare_attachment(
                sampler=Mock(), session_factory=sessionmaker(bind=engine),
                database=database, spool_path=spool_dir / "pending.db",
            )
        assert not (spool_dir / "pending.db").exists()
    finally:
        engine.dispose()


def test_low_disk_space_blocks_spool_initialization(tmp_path, monkeypatch):
    from collections import namedtuple
    from app.scanner.iv_skew_flip import spool_attachment

    database = tmp_path / "app.db"
    with sqlite3.connect(database) as db:
        db.execute(
            "CREATE TABLE iv_option_observations "
            "(token TEXT NOT NULL, source_timestamp_ns INTEGER NOT NULL, "
            "native_iv_capture_digest TEXT, iv_change_since_prev FLOAT, "
            "iv_interval_seconds FLOAT)"
        )
        db.execute(
            "CREATE UNIQUE INDEX uq_iv_option_observation_source "
            "ON iv_option_observations(token, source_timestamp_ns)"
        )
    spool_dir = tmp_path / "isolated"
    spool_dir.mkdir()
    engine = create_engine(f"sqlite:///{database}")
    Usage = namedtuple("Usage", "total used free")
    monkeypatch.setattr(spool_attachment.shutil, "disk_usage",
                        lambda _: Usage(1024, 1024, 0))
    try:
        with pytest.raises(RuntimeError, match="IV_SPOOL_INSUFFICIENT_FREE_SPACE"):
            prepare_attachment(
                sampler=Mock(), session_factory=sessionmaker(bind=engine),
                database=database, spool_path=spool_dir / "pending.db",
            )
        assert not (spool_dir / "pending.db").exists()
    finally:
        engine.dispose()


def test_spool_connection_is_closed_after_success_and_failure(tmp_path, monkeypatch):
    from app.scanner.iv_skew_flip import durable_spool

    spool = durable_spool.DurableIVSpool(tmp_path / "isolated.db")
    original_connect = durable_spool.sqlite3.connect
    connections = []

    class TrackingConnection:
        def __init__(self, actual):
            self.actual = actual
            self.closed = False

        def __getattr__(self, name):
            return getattr(self.actual, name)

        def __enter__(self):
            self.actual.__enter__()
            return self

        def __exit__(self, *args):
            return self.actual.__exit__(*args)

        def close(self):
            self.closed = True
            self.actual.close()

    def tracked_connect(*args, **kwargs):
        connection = TrackingConnection(original_connect(*args, **kwargs))
        connections.append(connection)
        return connection

    monkeypatch.setattr(durable_spool.sqlite3, "connect", tracked_connect)
    assert spool.append("T:1", {"token": "T", "source_timestamp_ns": 1})
    assert spool.pending_count() == 1
    with pytest.raises(ValueError):
        spool.peek(0)
    with pytest.raises(durable_spool.SpoolIdentityConflictError):
        spool.append("T:1", {"token": "T", "source_timestamp_ns": 2})
    assert connections and all(connection.closed for connection in connections)


def test_worker_stop_timeout_does_not_detach_sampler():
    sampler = Mock()
    pipeline = Mock()
    pipeline.stop.return_value = False
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    attachment.started = True
    assert attachment.stop(timeout=0.01) is False
    sampler.detach_durable_history.assert_not_called()
    assert attachment.started


def test_sampler_detach_checks_owner():
    from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler

    sampler = object.__new__(IVOneSecondSampler)
    sampler._sample_lock = Lock()
    sampler._thread = None
    owner = object()
    sampler._durable_history_pipeline = owner
    with pytest.raises(RuntimeError, match="IV_DURABLE_HISTORY_OWNER_MISMATCH"):
        sampler.detach_durable_history(object())
    assert sampler._durable_history_pipeline is owner
    sampler.detach_durable_history(owner)
    assert sampler._durable_history_pipeline is None


def test_runtime_opt_in_factory_defaults_off():
    from inspect import signature
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
    parameter = signature(IVSkewFlipRuntime).parameters["durable_iv_attachment_factory"]
    assert parameter.default is None


def test_runtime_shutdown_stops_spool_after_sampler(tmp_path):
    # Runtime's production shutdown ordering must never stop a spool before
    # the sampler has quiesced. Test with lightweight fake owners.
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
    runtime = object.__new__(IVSkewFlipRuntime)
    calls = []
    sampler = Mock()
    sampler._thread = None
    sampler.stop.side_effect = lambda: calls.append("sampler")
    attachment = Mock()
    attachment.stop.side_effect = lambda: calls.append("spool") or True
    runtime._samplers = {"NIFTY_WEEKLY": sampler}
    runtime._retired_sampler_handover = {}
    runtime._durable_iv_attachments = {"NIFTY_WEEKLY": attachment}
    runtime._option_feeds = {}
    runtime._equity_feed = None
    runtime._lock = __import__("threading").RLock()
    runtime._active_refresh_cycles = {}
    runtime._stopping = False
    runtime._last_error = {}
    runtime.spot_feed = Mock()
    runtime.future_feed = Mock()
    runtime.broker_iv_cache = None
    runtime.model_iv_lane = Mock()
    runtime.ai_shadow_lane = None
    runtime.research_capture = None
    runtime.feed_manager = None
    runtime.close_feed_manager = False
    runtime._stop = Event()
    runtime._telegram_wakeup = Event()
    runtime._alert_wakeup = Event()
    runtime._thread = None
    runtime._telegram_thread = None
    # Test only ordering, not the unrelated runtime state reset.
    try:
        runtime._stop_resources_locked()
    except AttributeError:
        pass
    assert calls[:2] == ["sampler", "spool"]


def test_failed_process_start_retains_ownership_until_confirmed_stop():
    sampler = Mock()
    pipeline = Mock()
    pipeline.isolated_maintenance = True
    pipeline.start.side_effect = RuntimeError("startup failed")
    pipeline.stop.side_effect = [False, True]
    attachment = IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
    with pytest.raises(RuntimeError, match="startup failed"):
        attachment.start()
    assert not attachment.started
    assert attachment.stop(timeout=.01) is False
    assert attachment.stop(timeout=1) is True
    assert attachment.stop(timeout=1) is True
    assert pipeline.stop.call_count == 2
    sampler.configure_durable_history.assert_not_called()
    sampler.detach_durable_history.assert_not_called()
