"""Opt-in IV spool attachment with explicit lifecycle ownership.

No production runtime imports or activates this module automatically.
Call only after native-IV schema preflight passes and an operator approves
the rollout. The spool is isolated from the destination database.
"""
from __future__ import annotations

from pathlib import Path
import shutil
from threading import Thread
from typing import Any

from .durable_spool import DurableIVSpool
from .native_iv_preflight import inspect_database
from .spool_integration import DurableIVHistoryPipeline


class IVSpoolAttachment:
    def __init__(self, *, sampler: Any, pipeline: DurableIVHistoryPipeline):
        self.sampler = sampler
        self.pipeline = pipeline
        self.started = False
        self._pipeline_start_attempted = False

    def start(self) -> None:
        if self.started:
            # Only the process pipeline has live-recorder restart semantics.
            if getattr(self.pipeline, "isolated_maintenance", False) is True:
                self.pipeline.ensure_running()
            return
        # Switching a running sampler from direct SQL to spool is unsafe:
        # it can race with a sampling cycle and its source cursor ACK.
        thread = getattr(self.sampler, '_thread', None)
        if isinstance(thread, Thread) and thread.is_alive():
            raise RuntimeError('IV_SPOOL_ATTACH_REQUIRES_STOPPED_SAMPLER')
        # A startup exception may leave a process that owns the spool.
        # Record that ownership even before sampler configuration succeeds.
        self._pipeline_start_attempted = True
        self.pipeline.start()
        try:
            self.sampler.configure_durable_history(self.pipeline)
        except BaseException:
            if not self.pipeline.stop():
                raise RuntimeError("IV_SPOOL_WORKER_STOP_TIMEOUT")
            self._pipeline_start_attempted = False
            raise
        self.started = True

    def stop(self, timeout: float = 5.0) -> bool:
        # Shutdown may be requested twice (rollover followed by runtime stop).
        # A detached attachment must not detach the same pipeline again.
        if not self.started:
            # A process startup timeout may still own a worker. Stop that
            # owner even if sampler configuration never completed.
            if not self._pipeline_start_attempted:
                return True
            stopped = self.pipeline.stop(timeout)
            if stopped:
                self._pipeline_start_attempted = False
            return stopped
        # The sampler must stop producing before the spool drain stops.
        # Otherwise queued samples can grow with no active destination worker.
        thread = getattr(self.sampler, "_thread", None)
        if isinstance(thread, Thread) and thread.is_alive():
            raise RuntimeError("IV_SPOOL_SAMPLER_STILL_RUNNING")
        stopped = self.pipeline.stop(timeout)
        if stopped:
            # Do not leave a stopped worker configured as the sampler's
            # persistence destination; a later sampler restart would enqueue
            # data with no drain owner.
            self.sampler.detach_durable_history(self.pipeline)
            self.started = False
            self._pipeline_start_attempted = False
        return stopped

    def health(self) -> dict:
        return {"attached": self.started, **self.pipeline.health()}


def prepare_attachment(
    *, sampler: Any, session_factory: Any, database: str | Path,
    spool_path: str | Path, batch_size: int = 512, max_pending: int = 100_000,
    process_isolation: bool = False,
) -> IVSpoolAttachment:
    schema = inspect_database(database)
    if not schema["ready"]:
        raise RuntimeError("IV_NATIVE_SCHEMA_NOT_READY")
    destination = Path(database).resolve()
    # A schema-ready but unrelated SQLite file is not a safe destination.
    # Validate that the SQLAlchemy session actually targets this database.
    session = session_factory()
    try:
        bind = session.get_bind()
        if bind.dialect.name != 'sqlite':
            raise RuntimeError('IV_SPOOL_DESTINATION_NOT_SQLITE')
        url = bind.url
        bound_database = url.database
        if not bound_database or Path(bound_database).resolve() != destination:
            raise RuntimeError('IV_SPOOL_DESTINATION_MISMATCH')
    finally:
        session.close()
    # Conflict-ignore destination writes require an actual SQLite UNIQUE
    # constraint/index on the exact source identity pair.
    with session_factory() as verify_session:
        from sqlalchemy import text as sql_text
        indexes = verify_session.execute(
            sql_text('PRAGMA index_list("iv_option_observations")')
        ).all()
        identity_index_found = False
        for index in indexes:
            if not index[2] or index[4]:
                continue
            index_name = str(index[1]).replace('"', '""')
            columns = verify_session.execute(
                sql_text(f'PRAGMA index_info("{index_name}")')
            ).all()
            if [column[2] for column in columns] == [
                "token", "source_timestamp_ns"
            ]:
                identity_index_found = True
                break
        if not identity_index_found:
            raise RuntimeError('IV_SPOOL_SOURCE_UNIQUE_INDEX_MISSING')
    spool_file = Path(spool_path).resolve()
    if spool_file == destination:
        raise ValueError("IV_SPOOL_MUST_USE_SEPARATE_DATABASE")
    if not callable(getattr(sampler, "configure_durable_history", None)) or not callable(
        getattr(sampler, "detach_durable_history", None)
    ):
        raise TypeError("IV_SAMPLER_ATTACHMENT_UNSUPPORTED")
    # Never let SQLite create a spool in an unintended/missing directory.
    # Deployment must provision and permission the isolated location first.
    if not spool_file.parent.is_dir():
        raise RuntimeError('IV_SPOOL_DIRECTORY_MISSING')
    if spool_file.exists() and not spool_file.is_file():
        raise RuntimeError('IV_SPOOL_PATH_NOT_FILE')
    if spool_file.parent.resolve() == destination.parent.resolve():
        raise RuntimeError('IV_SPOOL_REQUIRES_ISOLATED_DIRECTORY')
    # A bounded row count is not a bounded disk footprint. Reject initial
    # attachment on nearly full filesystems before SQLite creates WAL files.
    # Runtime capacity monitoring remains a separate rollout requirement.
    if shutil.disk_usage(spool_file.parent).free < 512 * 1024 * 1024:
        raise RuntimeError('IV_SPOOL_INSUFFICIENT_FREE_SPACE')
    spool = DurableIVSpool(spool_file, max_pending=max_pending)
    if process_isolation:
        from .spool_integration import ProcessIVHistoryPipeline
        pipeline = ProcessIVHistoryPipeline(
            spool=spool, session_factory=session_factory, database=destination,
            symbol=sampler.config.symbol, history_seconds=sampler.history_limit,
            batch_size=batch_size,
        )
    else:
        pipeline = DurableIVHistoryPipeline(
            spool=spool, session_factory=session_factory, batch_size=batch_size,
        )
    return IVSpoolAttachment(sampler=sampler, pipeline=pipeline)
