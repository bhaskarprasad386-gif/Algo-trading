"""Identical durable admission configuration for either feed-owner process."""
from __future__ import annotations

from .shared_index_ingress_guard import require_no_unreconciled_secondary_spool
from .shared_index_observation_journal import SharedIndexObservationJournal
from .shared_index_spool_recorder import SharedIndexSpoolRecorder
from .shared_index_recorder_process import SharedIndexRecorderProcess


def create_shared_index_observation_journal(
    settings, *, external_replay_enabled: bool = False, dedicated_owner: bool = False,
    embedded_live_only: bool = False,
) -> SharedIndexObservationJournal | SharedIndexRecorderProcess:
    """Construct (but do not start) the mandatory owner-side spool/recorder."""
    # The rejected experimental ingress used a second write-ahead spool.
    # Never silently ignore, delete or automatically import its pending data.
    require_no_unreconciled_secondary_spool(settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB)
    if (getattr(settings, "SHARED_INDEX_SEGMENTED_SPOOL_ENABLED", False)
            and not getattr(settings, "SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED", False)):
        raise ValueError("segmented spool requires microbatch admission")
    if (getattr(settings, "SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED", False)
            and not getattr(settings, "SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED", False)):
        raise ValueError("microbatch admission requires continuation admission")
    isolated = getattr(settings, "SHARED_INDEX_RECORDER_PROCESS_ENABLED", False)
    if isolated and getattr(settings, "SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED", False):
        raise ValueError("embedded receipt qualification cannot be combined with isolated recorder")
    if getattr(settings, "SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED", False) and not isolated:
        raise ValueError("continuation admission requires isolated recorder")
    if embedded_live_only and (dedicated_owner or external_replay_enabled):
        raise ValueError("embedded live-only mode must not start external replay")
    if isolated:
        if embedded_live_only:
            # Lifespan acquires this lease before constructing the recorder.
            # Only one websocket owner and one recorder may hold these files.
            if not getattr(settings, "SHARED_INDEX_OWNER_LOCK", ""):
                raise ValueError("embedded isolated recorder requires exclusive feed owner lease")
            if getattr(settings, "SHARED_INDEX_SEGMENTED_SPOOL_ENABLED", False):
                raise ValueError("embedded live-only recorder does not migrate spool format")
            if not getattr(settings, "SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED", False):
                raise ValueError("embedded isolated recorder requires nonblocking continuation admission")
        elif not dedicated_owner or not external_replay_enabled:
            raise ValueError("isolated recorder requires dedicated owner and external replay; embedded journal is not migrated")
    journal_type = SharedIndexRecorderProcess if isolated else SharedIndexObservationJournal
    process_options = {"live_only": embedded_live_only} if isolated else {}
    return journal_type(
        settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB,
        queue_capacity=settings.SHARED_INDEX_OBSERVATION_QUEUE_MAX,
        batch_size=settings.SHARED_INDEX_OBSERVATION_BATCH_SIZE,
        flush_seconds=settings.SHARED_INDEX_OBSERVATION_FLUSH_SECONDS,
        put_timeout_seconds=settings.SHARED_INDEX_OBSERVATION_PUT_TIMEOUT_SECONDS,
        spool_path=f"{settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB}.spool",
        spool_max_bytes=1024 * 1024 * 1024,
        spool_checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
        external_replay_enabled=external_replay_enabled,
        spool_segmented=getattr(settings, "SHARED_INDEX_SEGMENTED_SPOOL_ENABLED", False),
        **process_options,
    )

