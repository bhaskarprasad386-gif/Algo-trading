"""Single recovery policy for embedded and dedicated Shared Index feed owners.

This module never constructs a broker manager or imports the ASGI application.
The caller supplies its sole runner, recorder, and serialized lifecycle owner.
"""
from __future__ import annotations

import asyncio
from app.core.daemon_worker import run_blocking_daemon
from .shared_index_recovery_health import degraded_event_transport_lanes, lane_local_recovery_eligible



def start_shared_index_recorder_isolated(journal, *, app_logger) -> bool:
    """Start the durable owner without making ASGI availability depend on disk readiness.

    Only a known recorder fault is isolated. The existing serialized recovery
    loop retains the journal and retries it. Never authorize a volatile ACK.
    """
    from .shared_index_spool_recorder import SpoolRecorderError

    # Only the isolated child-backed recorder may start asynchronously.
    # Embedded journals retain their original synchronous safety semantics.
    background_start = getattr(type(journal), "start_in_background", None)
    if callable(background_start):
        def _report_startup_failure(exc):
            app_logger.error(
                "Isolated durable recorder startup failed; durable admission fenced: {}", exc
            )
        try:
            journal.start_in_background(on_failure=_report_startup_failure)
        except Exception:
            # Thread creation, an already-fenced recorder, or a rejected
            # startup request must not abort ASGI lifespan. No readiness or
            # durable ACK is granted by this failure path.
            app_logger.exception(
                "Isolated durable recorder could not schedule startup; "
                "admission remains fenced until explicit recovery"
            )
            return False
        return True  # Scheduled, NOT a durable-ready acknowledgement.

    try:
        journal.start()
    except SpoolRecorderError:
        app_logger.exception(
            "Durable recorder startup failed; admission remains fenced "
            "until shared-index recovery confirms readiness"
        )
        return False
    return True


def recover_shared_index_recorder(journal) -> tuple[bool, bool]:
    # Do not block the serialized recovery owner on full journal diagnostics.
    reader = getattr(journal, "recorder_snapshot", None)
    if not callable(reader):
        reader = lambda: journal.snapshot().get("recorder", {})
    def healthy(state):
        return (isinstance(state, dict) and state.get("failed") is False
                and state.get("running", True) is True
                and state.get("enabled", True) is True)

    # A newly spawned recorder has not yet completed its bounded startup.
    # Never issue concurrent recovery or mistake this transient state for
    # durable readiness; the next recovery iteration rechecks the owner.
    startup_thread = getattr(journal, "_background_start_thread", None)
    if startup_thread is not None and startup_thread.is_alive() is True:
        return True, False

    recorder_state = reader()
    # Explicit non-spool journal configurations have no recorder owner to
    # restart. They must not prevent the shared runner from cold-starting.
    if recorder_state == {"enabled": False}:
        return False, False
    restarted = False
    if isinstance(recorder_state, dict) and recorder_state.get("failed") is True:
        restarted = bool(journal.retry_spool_recorder())
        # A successful restart is not evidence of continuing health. Read the
        # new owner, including its readiness/liveness, before releasing fencing.
        recorder_state = reader()
    return not healthy(recorder_state), restarted



async def run_shared_index_recovery_loop(
    shared_index_market_data_runner,
    shared_index_lifecycle_worker,
    shared_index_observation_journal,
    *,
    app_logger,
    owned_recovery_step,
    run_blocking_daemon=run_blocking_daemon,
    sleep=asyncio.sleep,
    classify_lanes=degraded_event_transport_lanes,
    strict_shutdown: bool = False,
    shutdown_timeout: float = 5.0,
) -> None:
    """Start the data-only shared index runner and retry transient master/feed failures."""
    retry_delay = 5.0
    max_retry_delay = 60.0
    # A failed OFF can fence the runner before every subordinate owner has
    # drained. Retry that OFF through the same FIFO owner, not merely ON.
    teardown_pending = False
    storage_recovery_rows = None
    # Only the explicitly qualified primary-live mode has an independent
    # non-durable input path. Legacy/durable-first mode must wait for ACK
    # readiness exactly as before.
    primary_live = (
        getattr(shared_index_market_data_runner, "primary_live_enabled", False) is True
        and getattr(shared_index_observation_journal, "supports_independent_live_start", False) is True
    )
    recorder_task = None
    try:
        while True:
            # A live runner is healthy only while all three bounded event lanes
            # retain their workers. Queue overflow, a state/journal handler
            # exception, or an unexpected worker exit fences that lane. Recover
            # through the same serialized runner lifecycle owner; never create
            # another broker manager/socket or mutate subscriptions directly.
            try:
                health = await run_blocking_daemon(
                    shared_index_market_data_runner.health_snapshot,
                    thread_name="shared-index-recovery-health",
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                app_logger.warning("Shared index recovery health read failed: {}", exc)
                await sleep(retry_delay)
                retry_delay = min(max_retry_delay, max(5.0, retry_delay * 2.0))
                continue
            # A stop/start crossing the diagnostic sample invalidates its
            # ownership view; resample before initiating another transition.
            if health.get("readiness", {}).get("snapshot_consistent") is False:
                await sleep(5.0)
                continue
            recorder_failed = False
            recorder_pending = False
            recorder_restarted = False
            journal = shared_index_observation_journal
            if journal is not None:
                try:
                    if primary_live:
                        # Never await a slow child startup/recovery on the live
                        # lifecycle supervisor. Retain exactly one owned task;
                        # only its completed readiness sample can clear a fence.
                        if recorder_task is None:
                            recorder_task = asyncio.create_task(
                                owned_recovery_step(recover_shared_index_recorder, journal),
                                name="shared-index-recorder-recovery",
                            )
                        if recorder_task.done():
                            completed, recorder_task = recorder_task, None
                            recorder_failed, recorder_restarted = completed.result()
                        else:
                            # Unknown readiness is not a successful receipt
                            # or a confirmed storage fault. Wait for a sample
                            # without backing off the live health polling.
                            recorder_pending = True
                            recorder_failed = True
                    else:
                        recorder_failed, recorder_restarted = await owned_recovery_step(
                            recover_shared_index_recorder, journal,
                        )
                    if recorder_restarted:
                        app_logger.warning(
                            "Shared index durable recorder restarted from its last committed checkpoint"
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    recorder_failed = True
                    app_logger.error("Shared index durable recorder recovery failed: {}", exc)

            lifecycle = health.get("lifecycle", {})
            hub = health.get("consumer_hub", {})
            transport = health.get("event_transport", {})
            recovery = health.get("instrument_recovery", {})
            # Also reconcile retained ownership after incomplete startup
            # cleanup (or a prior failed stop), even without a local flag.
            retained_off = not health.get("enabled") and (
                any(lifecycle.get(key) is True for key in ("spot_active", "options_active", "futures_active"))
                or hub.get("enabled") is True
                or transport.get("enabled") is True
                or bool(transport.get("total_worker_count"))
                or recovery.get("enabled") is True
                or recovery.get("worker_alive") is True
                or any(consumer.get("worker_alive") for consumer in hub.get("consumers", {}).values())
            )
            if recorder_failed and (
                not primary_live or health.get("enabled") or teardown_pending or retained_off
            ):
                # An isolated durable-recorder fault must NOT tear down healthy
                # broker sockets or interrupt live scanner evaluation. Keep an
                # active runner alive while the recorder recovers in-place; only
                # complete teardown if the runner was already stopping/retained.
                try:
                    if not health.get("enabled") and (teardown_pending or retained_off):
                        if storage_recovery_rows is None:
                            storage_recovery_rows = await run_blocking_daemon(
                                shared_index_market_data_runner.instrument_rows_snapshot,
                                thread_name="shared-index-storage-recovery-rows",
                            )
                        teardown_pending = True
                        await shared_index_lifecycle_worker.run(shared_index_market_data_runner.stop)
                        teardown_pending = False
                    if not recorder_pending:
                        app_logger.warning("Shared index durable recorder fault isolated; keeping healthy broker sockets active")
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    app_logger.error("Shared index storage-fault teardown failed: {}", exc)
                if recorder_pending:
                    await sleep(5.0)
                else:
                    await sleep(retry_delay)
                    retry_delay = min(max_retry_delay, max(5.0, retry_delay * 2.0))
                continue
            if health.get("enabled") or teardown_pending or retained_off:
                degraded = classify_lanes(transport) if health.get("enabled") else {}
                if teardown_pending or retained_off:
                    degraded["lifecycle"] = "INCOMPLETE_OFF_RETRY_REQUIRED"
                durable_fence_active = health.get("state", {}).get("durable_admission_failed") is True
                clear_durable_fence = journal is not None and (recorder_restarted or durable_fence_active) and not recorder_failed
                if durable_fence_active and journal is None:
                    # No recorder can establish recovery. Retain ownership and
                    # the admission fence rather than reauthorizing blindly.
                    await sleep(retry_delay)
                    continue
                state_errors = health.get("state", {}).get("durable_admission_errors")
                fence_kwargs = ({"expected_admission_errors": state_errors}
                                if type(state_errors) is int else {})
                if recorder_failed:
                    degraded["durable_recorder"] = "FAILED"
                if not degraded and not clear_durable_fence:
                    retry_delay = 5.0
                    await sleep(5.0)
                    continue
                if clear_durable_fence and not degraded:
                    try:
                        cleared = await shared_index_lifecycle_worker.run(
                            shared_index_market_data_runner.clear_durable_admission_fence,
                            **fence_kwargs,
                        )
                        if cleared is not False:
                            app_logger.warning("Cleared shared index durable admission fence after recorder recovery")
                        else:
                            app_logger.warning("Recorder admission fault changed during recovery; retaining fence")
                        retry_delay = 5.0
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        app_logger.error("Failed to clear shared index durable admission fence: {}", exc)
                    await sleep(retry_delay)
                    continue
                if lane_local_recovery_eligible(degraded):
                    # An isolated worker fault (including after recorder recovery)
                    # does not justify tearing down any broker socket or resetting
                    # another lane's state. Stalled old threads are retained and
                    # retried in place.
                    local_recovered = False
                    try:
                        local = await shared_index_lifecycle_worker.run(
                            shared_index_market_data_runner.recover_event_transport_lanes,
                            lanes=tuple(sorted(degraded)),
                            clear_durable_fence=clear_durable_fence,
                            **(fence_kwargs if clear_durable_fence else {}),
                        )
                        if local.get("status") == "RECOVERED":
                            app_logger.warning("Shared index lane-local event recovery completed: {}", local)
                            retry_delay = 5.0
                            local_recovered = True
                        elif local.get("status") == "SHARED_ADMISSION_FAILED":
                            # Race with a newly failed durable writer; re-read
                            # recorder and runner health before global recovery.
                            app_logger.warning("Shared admission fenced during lane recovery; resampling")
                        else:
                            app_logger.warning("Shared index lane-local recovery pending: {}", local)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        app_logger.error("Shared index lane-local recovery failed: {}", exc)
                    await sleep(retry_delay)
                    if not local_recovered:
                        retry_delay = min(max_retry_delay, max(5.0, retry_delay * 2.0))
                    continue
                app_logger.error(
                    "Shared index event transport degraded; restarting existing runner owners only: {}",
                    degraded,
                )
                try:
                    rows = await run_blocking_daemon(
                        shared_index_market_data_runner.instrument_rows_snapshot,
                        thread_name="shared-index-recovery-instrument-rows",
                    )
                    teardown_pending = True
                    await shared_index_lifecycle_worker.run(shared_index_market_data_runner.stop)
                    teardown_pending = False
                    if not rows:
                        raise RuntimeError("cannot recover shared runner without its last good instrument master")
                    recovered = await shared_index_lifecycle_worker.run(
                        shared_index_market_data_runner.start,
                        instrument_rows=rows,
                    )
                    if not recovered.get("enabled"):
                        raise RuntimeError(
                            f"shared runner recovery did not start: {recovered.get('last_error')}"
                        )
                    app_logger.warning(
                        "Shared index runner recovered after event transport fault; broker ownership remains unchanged"
                    )
                    storage_recovery_rows = None
                    retry_delay = 10.0
                    await sleep(5.0)
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    app_logger.error("Shared index event transport recovery failed: {}", exc)
                    await sleep(retry_delay)
                    retry_delay = min(max_retry_delay, max(5.0, retry_delay * 2.0))
                    continue
            try:
                if recorder_failed:
                    app_logger.warning(
                        "Starting independent primary live feed before historical readiness is confirmed; "
                        "no durable receipts are authorized"
                    )
                rows = storage_recovery_rows
                if not rows:
                    rows = await run_blocking_daemon(
                        shared_index_market_data_runner.instrument_master.download,
                        thread_name="shared-index-instrument-master-fetch",
                    )
                if not rows:
                    raise RuntimeError("Angel One instrument master returned no rows")
                snapshot = await shared_index_lifecycle_worker.run(
                    shared_index_market_data_runner.start, instrument_rows=rows
                )
                if snapshot.get("enabled"):
                    storage_recovery_rows = None
                    retry_delay = 10.0
                    await sleep(15.0)
                    continue
                app_logger.warning("Shared index data runner did not start: {}", snapshot.get("last_error"))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                app_logger.warning("Shared index data runner startup/recovery failed: {}", exc)
            await sleep(retry_delay)
            retry_delay = min(max_retry_delay, max(5.0, retry_delay * 2.0))
    finally:
        try:
            # FIFO lifecycle ownership: if startup is still inside the broker SDK,
            # this stop is queued behind it and cannot be overtaken by a late ON.
            await shared_index_lifecycle_worker.close(
                shared_index_market_data_runner.stop, timeout=shutdown_timeout
            )
        except Exception:
            app_logger.exception("Shared index data runner shutdown failed")
            if strict_shutdown:
                raise
        finally:
            if recorder_task is not None:
                # Shutdown still owns the mutating recorder operation. The
                # production owned-recovery helper joins on cancellation.
                # Stop the broker first, then retire the recorder task before
                # its caller closes the journal. Never abandon a child startup.
                recorder_task.cancel()
                await asyncio.gather(recorder_task, return_exceptions=True)

