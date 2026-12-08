"""Identical durable admission configuration for either feed-owner process."""
from __future__ import annotations

from .shared_index_observation_journal import SharedIndexObservationJournal
from .shared_index_spool_recorder import SharedIndexSpoolRecorder


def create_shared_index_observation_journal(settings, *, external_replay_enabled: bool = False) -> SharedIndexObservationJournal:
    """Construct (but do not start) the mandatory owner-side spool/recorder."""
    return SharedIndexObservationJournal(
        settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB,
        queue_capacity=settings.SHARED_INDEX_OBSERVATION_QUEUE_MAX,
        batch_size=settings.SHARED_INDEX_OBSERVATION_BATCH_SIZE,
        flush_seconds=settings.SHARED_INDEX_OBSERVATION_FLUSH_SECONDS,
        put_timeout_seconds=settings.SHARED_INDEX_OBSERVATION_PUT_TIMEOUT_SECONDS,
        spool_path=f"{settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB}.spool",
        spool_max_bytes=1024 * 1024 * 1024,
        spool_checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
        external_replay_enabled=external_replay_enabled,
    )
