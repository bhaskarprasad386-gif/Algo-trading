"""Dedicated data-only feed owner entry point (not enabled in production yet).

No ASGI application, strategy, order engine, or extra WebSocket is started.
This process is mutually exclusive with the embedded owner through the same
OS lease. The external mailbox is latest-only; journal-based consumer parity
is required before any production cutover.
"""
from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
import signal
import sys

from .feed_owner_lease import PRODUCTION_FEED_OWNER_LOCK, FeedOwnerLeaseUnavailable, acquire_feed_owner_lease
from .shared_index_lifecycle_worker import SerializedLifecycleWorker
from .shared_index_process_snapshot import FeedProcessSnapshotPublisher, validate_snapshot_destination
from .shared_index_recovery_controller import run_shared_index_recovery_loop

EXIT_OWNER_BUSY = 73
EXIT_CONFIGURATION = 78


async def _await_owned_step(function, *args):
    """Do not abandon a mutating recorder operation on task cancellation."""
    operation = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(operation)
    except asyncio.CancelledError:
        try:
            await asyncio.shield(operation)
        except Exception:
            # The recovery controller/strict shutdown owns resource release.
            pass
        raise


async def serve_feed_owner(runner, journal, publisher, *, logger, stopped: asyncio.Event,
                           lifecycle_worker=None, manager_close=None) -> None:
    """Own one runner lifecycle and stop in order; reusable by synthetic tests.

    If strict runner retirement fails, do not close journal handles beneath a
    live handler. Propagate failure, allowing the supervising OS to kill the
    whole process while its exclusive lease remains held.
    """
    worker = lifecycle_worker or SerializedLifecycleWorker()
    journal.start()
    task = asyncio.create_task(run_shared_index_recovery_loop(
        runner, worker, journal,
        app_logger=logger, owned_recovery_step=_await_owned_step,
        strict_shutdown=True, shutdown_timeout=30.0,
    ))
    wait_stop = asyncio.create_task(stopped.wait())
    try:
        publisher.start()
        done, _ = await asyncio.wait((task, wait_stop), return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            # A healthy recovery loop is long-lived. Preserve unexpected
            # failures instead of leaving an owner that no longer recovers.
            await task
            raise RuntimeError("shared feed recovery controller exited unexpectedly")
    finally:
        wait_stop.cancel()
        await asyncio.gather(wait_stop, return_exceptions=True)
        # Stop exports before stopping feed generation. A crashed owner is
        # fenced by process identity and an expired heartbeat at the reader.
        try:
            if not await asyncio.to_thread(publisher.stop):
                logger.warning("Shared feed snapshot publisher failed to retire within budget")
        except Exception:
            logger.exception("Shared feed snapshot publisher shutdown failed")
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        # A non-cancellation retirement error propagates, deliberately
        # leaving journal/manager resources to process exit.
        if manager_close is not None:
            await asyncio.to_thread(manager_close)
        await asyncio.to_thread(journal.close)


def validate_configuration(settings, snapshot_path: Path, *, roster_dictionary_directory: Path | None = None) -> None:
    if settings.SHARED_INDEX_OWNER_LOCK != PRODUCTION_FEED_OWNER_LOCK:
        raise ValueError("dedicated feed requires the canonical production owner lease")
    if not settings.SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED:
        raise ValueError("dedicated feed requires durable admission")
    if settings.LIVE_MARKET_DATA_PERSISTENCE_ENABLED:
        raise ValueError("legacy generic live persistence must remain disabled")
    if (getattr(settings, "SHARED_INDEX_SEGMENTED_SPOOL_ENABLED", False)
            and not getattr(settings, "SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED", False)):
        raise ValueError("segmented spool requires microbatch admission")
    if (getattr(settings, "SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED", False)
            and not getattr(settings, "SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED", False)):
        raise ValueError("microbatch admission requires continuation admission")
    if (getattr(settings, "SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED", False)
            and getattr(settings, "SHARED_INDEX_RECORDER_PROCESS_ENABLED", False)):
        raise ValueError("embedded receipt qualification cannot be combined with isolated recorder")
    if (getattr(settings, "SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED", False)
            and not getattr(settings, "SHARED_INDEX_RECORDER_PROCESS_ENABLED", False)):
        raise ValueError("continuation admission requires isolated recorder")
    journal = Path(settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB)
    segment_dir = Path(str(journal) + ".spool.segments").resolve()
    if snapshot_path.resolve().is_relative_to(segment_dir):
        raise ValueError("snapshot path overlaps segmented spool")
    if roster_dictionary_directory is not None:
        directory = roster_dictionary_directory.resolve(strict=True)
        if not directory.is_dir():
            raise ValueError("roster dictionary requires a provisioned directory")
        protected = (journal.resolve(), Path(str(journal) + ".spool").resolve(),
                     segment_dir, snapshot_path.resolve(), Path(settings.SHARED_INDEX_OWNER_LOCK).resolve())
        if any(item.is_relative_to(directory) or directory.is_relative_to(item) for item in protected):
            raise ValueError("roster dictionary overlaps protected feed storage")
    validate_snapshot_destination(snapshot_path, protected_paths=(
        settings.SHARED_INDEX_OWNER_LOCK, journal, str(journal) + ".spool",
    ))


async def _serve_production(settings, path: Path, *, roster_dictionary_directory: Path | None = None) -> None:
    from app.core.logger import app_logger
    from .common_strategy_feed import close_shared_common_manager
    from .shared_index_market_data_runner import SharedIndexMarketDataRunner
    from .shared_index_runtime_factory import create_shared_index_observation_journal

    dictionary = None
    if roster_dictionary_directory is not None:
        from .admission_roster_dictionary import AdmissionRosterDictionary
        dictionary = AdmissionRosterDictionary(roster_dictionary_directory)
    journal = create_shared_index_observation_journal(settings, external_replay_enabled=True, dedicated_owner=True)
    embedded_receipts = (not getattr(settings, "SHARED_INDEX_RECORDER_PROCESS_ENABLED", False)
                         and getattr(settings, "SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED", False))
    runner = SharedIndexMarketDataRunner(
        admit=journal.admit_with_sequence,
        submit_admission=journal.submit_admission if embedded_receipts or getattr(settings, "SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED", False) else None,
        submit_batch_admission=journal.submit_batch_admission if embedded_receipts or getattr(settings, "SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED", False) else None,
        submit_sync_batch_admission=journal.submit_batch_admission if not (
            getattr(settings, "SHARED_INDEX_RECORDER_PROCESS_ENABLED", False)
            or embedded_receipts or getattr(settings, "SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED", False)
            or getattr(settings, "SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED", False)) else None,
        capture_admission_roster=dictionary is not None,
        admission_roster_dictionary=dictionary,
        decouple_live_from_durable=True,
        historical_overflow_spool_path=f"{settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB}.ingress_overflow",
    )
    publisher = FeedProcessSnapshotPublisher(runner, path, logger=app_logger, journal=journal)
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stopped.set)
    try:
        await serve_feed_owner(
            runner, journal, publisher, logger=app_logger, stopped=stopped,
            manager_close=close_shared_common_manager,
        )
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-path", required=True, type=Path)
    parser.add_argument("--roster-dictionary-directory", type=Path, default=None,
                        help="opt-in preflight descriptor evidence; qualify on a separate stamped journal")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check-config", action="store_true", help="validate local config without connecting or acquiring the owner lease")
    mode.add_argument("--enable-live-owner", action="store_true", help="explicitly permit this process to own the live broker feed")
    args = parser.parse_args(argv)
    from app.core.config import settings
    try:
        validate_configuration(settings, args.snapshot_path,
                               roster_dictionary_directory=args.roster_dictionary_directory)
    except (ValueError, OSError) as exc:
        print(f"Dedicated feed configuration refused: {exc}", file=sys.stderr)
        return EXIT_CONFIGURATION
    if args.check_config:
        print("Dedicated feed configuration valid (no broker connection attempted)")
        return 0
    try:
        # Acquire before creating journal or runner. Never fall back to a
        # second live owner if the current backend holds the lease.
        acquire_feed_owner_lease(settings.SHARED_INDEX_OWNER_LOCK)
    except FeedOwnerLeaseUnavailable:
        print("Dedicated feed owner refused: existing shared feed owner holds the lease", file=sys.stderr)
        return EXIT_OWNER_BUSY
    asyncio.run(_serve_production(settings, args.snapshot_path,
                                 roster_dictionary_directory=args.roster_dictionary_directory))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
