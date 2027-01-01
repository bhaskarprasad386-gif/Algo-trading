from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pathlib import Path
import json
from os import environ
from pydantic import BaseModel
import asyncio
import queue
import threading
import math
import time as time_module
import uuid
from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import func

from app.core.config import settings
from app.core.logger import app_logger
from app.core.daemon_worker import run_blocking_daemon, run_owned_blocking
from app.core.bounded_read_executor import BoundedReadExecutor, ReadExecutorBusy, ReadExecutorTimeout
from app.core.runtime_admission import RuntimeAdmission, RuntimeAdmissionMiddleware
from app.core.diagnostics import runtime_diagnostics
from app.core.exceptions import TradingAppException, trading_exception_handler, global_exception_handler
from app.core.database import engine, Base, SessionLocal, check_database, check_database_bounded, DatabaseHealthProbeBusy, DatabaseHealthProbeTimeout, database_pool_snapshot
from app.core.contention_telemetry import set_database_owner, reset_database_owner
from app.core.event_loop_telemetry import EventLoopLagMonitor
from app.core.snapshot_http_response import (
    runtime_diagnostics_responses, feed_health_responses, dashboard_responses,
)
from app.core.dashboard_stream_telemetry import DashboardStreamTelemetry
from app.core.schema_migrations import run_schema_migrations, verify_iv_option_observations_schema
from app.core.iv_basket_guards import install_iv_basket_immutability_guards
from app.models.broker_replay_eligibility_audit import BrokerReplayEligibilityAuditRecord  # noqa: F401 - register immutable operator review audit table
from app.models.broker_order_event import BrokerOrderEventRecord  # noqa: F401 - register durable broker callback event table
from app.models.execution_intent import ExecutionIntentRecord, ExecutionLegRecord, ExecutionIntentEventRecord, ExecutionFillRecord, ExecutionBrokerOrderRecord  # noqa: F401 - register durable execution and broker order identity tables
from app.models.broker_reconciliation import BrokerReconciliationRecord  # noqa: F401 - register durable reconciliation evidence
from app.models.iv_scanner_control import IVScannerControl, IVScannerControlMigration
from app.models.iv_option_observation import IVOptionObservation
from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent, IVEarlyEntryCooldown  # noqa: F401 - register durable IV early-entry alert tables
from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox  # noqa: F401 - register alert notification outbox
from app.models.iv_session_notice import IVSessionNotice  # noqa: F401 - register daily session notices
from app.models.iv_constituent_basket_version import IVConstituentBasketVersion  # noqa: F401 - register isolated IV basket history table
from app.market_data.client import MarketDataClient
from app.market_data.dashboard_snapshot_cache import cached_snapshot
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
from app.market_data.shared_index_lifecycle_worker import SerializedLifecycleWorker
from app.market_data.shared_index_recovery_controller import (
    recover_shared_index_recorder as _recover_shared_index_recorder,
    run_shared_index_recovery_loop,
)
from app.market_data.shared_index_runtime_factory import create_shared_index_observation_journal
from app.market_data.instruments import InstrumentMaster
from app.market_data.provider_quote_parity_store import SQLiteQuoteParityStore
from app.market_data.provider_quote_parity_routes import router as provider_quote_parity_router, configure_store as configure_provider_quote_parity_store, configure_worker as configure_provider_quote_parity_worker
from app.market_data.provider_quote_parity_worker import BoundedQuoteParityWorker
from app.market_data.provider_readiness_bridge import ProviderReadinessBridge
from app.vmi.routes import (
    get_vmi_worker,
    router as vmi_router,
    shutdown_vmi_runtime,
)
from app.scanner.early_impulse_auto_runtime import EarlyImpulseAutoRuntime
from app.scanner.early_impulse_alerts import EarlyImpulseAlerts
from app.scanner.early_impulse_health import EarlyImpulseHealth
from app.notifications.telegram import TelegramConfig, TelegramNotifier
from app.scanner.early_impulse_recovery import run_universe_reconcile
from app.instruments.routes import router as instruments_router
from app.strategy_engine.routes import router as arbitrage_router
from app.market_data.routes import router as market_data_router, configure_shared_index_runner_snapshot, configure_shared_index_runner_health_snapshot, configure_shared_index_runner_spot_snapshot, dashboard_exchange_health, build_dashboard_market_overview, _nse_market_is_open
from app.scanner.weekly_swing_scanner import router as weekly_swing_scanner_router, weekly_swing_daily_refresh_loop, configure_page_update_callback as configure_weekly_swing_page_push, nifty200_scan_status

from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
from app.scanner.iv_skew_flip.broker_iv import AngelOneBrokerIVCache
from app.scanner.iv_skew_flip.nse_fno_session import NSEFnoSessionPolicy
from app.scanner.iv_skew_flip.native_iv_capture import configured_history_sink
from app.scanner.iv_skew_flip.iv_provenance import valid_persisted_native_iv
from app.scanner.iv_skew_flip.model_iv_live import configured_model_iv_lane
from app.scanner.iv_skew_flip.alerts import AlertCooldownStore
from app.scanner.iv_skew_flip.angelone_option_snapshot import capture_angelone_option_snapshot
from app.scanner.iv_skew_flip.basket_registry import summarize_basket_registry
from app.scanner.iv_skew_flip.validation import SignalEvent, load_persisted_forward_outcomes, summarize_forward_outcomes, summarize_walk_forward_by_date
from app.models.iv_signal_event import IVSignalEvent
from app.scanner.page_push_websocket import router as page_push_websocket_router, configure_snapshot_provider as configure_page_push_snapshot, configure_payload_enricher, publish_page_update, page_push_publisher_snapshot, close_page_push_publisher, page_read_executor_snapshot
from app.scanner.early_impulse_routes import router as early_impulse_router, configure_shared_runner_adapter, page_snapshot as early_impulse_page_snapshot
from app.scanner.vpt_x_reversal_routes import router as vpt_x_reversal_router, configure_live_generation as configure_vptx_live_generation
from app.scanner.short_covering_long_unwinding.routes import router as positioning_router
from app.scanner.short_covering_long_unwinding.option_projection import OptionProjectionPublisher
from app.scanner.vptx_live_mailbox import FEED_PATH as VPTX_FEED_PATH, SharedTapePublisher
from app.intelligence.routes import router as intelligence_router
from app.alert_routes import router as alert_router
from app.backtesting.replay_routes import create_replay_router
from app.brokers.routes import router as brokers_router
from app.brokers.session_store import broker_sessions
from app.backtesting.download_status_routes import create_download_status_router
from app.backtesting.historical_download_status import HistoricalDownloadStatusStore
from app.backtesting.contract_master import ContractMasterCatalog
from app.backtesting.contract_master_sync import DailyContractMasterSync
from app.backtesting.universal_factory import create_universal_ledger
from app.backtesting.universal_result_routes import create_universal_result_router
from app.backtesting.universal_result_service import UniversalResultService

run_schema_migrations()
Base.metadata.create_all(bind=engine)
verify_iv_option_observations_schema(engine, raise_on_unready=True)
install_iv_basket_immutability_guards(engine)

# Reuse one process-local instrument-master manager for live feed/API resolution.
# Its own lazy cache prevents repeated OpenAPIScripMaster downloads.
instrument_master = InstrumentMaster()
shared_index_observation_journal: SharedIndexObservationJournal | SharedIndexRecorderProcess | None = None

def _admit_shared_index_record(record) -> tuple[bool, int | None]:
    journal = shared_index_observation_journal
    # Runner startup is gated on journal initialization; fail closed if the
    # durable sink is not available rather than publishing an unjournaled tick.
    if journal is None:
        return False, None
    return journal.admit_with_sequence(record)

def _submit_shared_index_batch(records):
    journal = shared_index_observation_journal
    if journal is None:
        raise RuntimeError("durable shared-index journal unavailable")
    return journal.submit_batch_admission(records)


def _submit_shared_index_record(record):
    return _submit_shared_index_batch((record,))


shared_index_market_data_runner = SharedIndexMarketDataRunner(
    instrument_master=instrument_master,
    admit=_admit_shared_index_record,
    submit_admission=_submit_shared_index_record if (
        settings.SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED or
        settings.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED) else None,
    submit_batch_admission=_submit_shared_index_batch if (
        settings.SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED or
        settings.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED) else None,
    submit_sync_batch_admission=_submit_shared_index_batch if not (
        settings.SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED or
        settings.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED or
        settings.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED) else None,
    backlog_batch_only=(settings.SHARED_INDEX_RECORDER_PROCESS_ENABLED and
                        not settings.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED),
)
shared_index_lifecycle_worker = SerializedLifecycleWorker()

def _shared_index_runner_health_snapshot() -> dict:
    snapshot = shared_index_market_data_runner.health_snapshot()
    journal = shared_index_observation_journal
    if journal is not None:
        snapshot["observation_journal"] = journal.snapshot()
    snapshot["admission_contract"] = {
        "live_only_isolation_profile": settings.SHARED_INDEX_LIVE_ONLY_ISOLATION_PROFILE,
        "durable_before_live_publication": True,
        "sqlite_commit_before_live_publication_required": False,
        "nonblocking_continuation_configured": settings.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED,
        "dedicated_recorder_configured": settings.SHARED_INDEX_RECORDER_PROCESS_ENABLED,
        "backlog_batch_only_configured": (settings.SHARED_INDEX_RECORDER_PROCESS_ENABLED
                                          and not settings.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED),
        "external_replay_configured": bool(settings.SHARED_INDEX_EXPORT_SNAPSHOT_PATH),
        "secondary_ingress_spool_enabled": False,
    }
    return snapshot

configure_shared_index_runner_snapshot(shared_index_market_data_runner.snapshot)
configure_shared_index_runner_spot_snapshot(shared_index_market_data_runner.dashboard_spot_snapshot)
configure_shared_index_runner_health_snapshot(_shared_index_runner_health_snapshot)
provider_quote_parity_store: SQLiteQuoteParityStore | None = None
provider_quote_parity_worker: BoundedQuoteParityWorker | None = None
provider_readiness_bridge = ProviderReadinessBridge()
_impulse_chat_id = str(settings.TELEGRAM_CHAT_ID or "").strip() or next(
    (item.strip() for item in str(settings.TELEGRAM_ADMIN_CHAT_IDS or "").split(",") if item.strip()),
    "",
)
_impulse_notifier = TelegramNotifier(TelegramConfig(
    bot_token=settings.TELEGRAM_BOT_TOKEN, enabled=settings.TELEGRAM_ENABLED,
))
if environ.get("EARLY_IMPULSE_DURABLE_DELIVERY") == "1":
    from app.scanner.early_impulse_durable_delivery import DurableImpulseDelivery
    early_impulse_alerts = DurableImpulseDelivery(
        _impulse_notifier, _impulse_chat_id,
        path=environ.get("EARLY_IMPULSE_OUTBOX_PATH", ""),
        confirmation_only=True,
        session_open=lambda: _nse_market_is_open(datetime.now(timezone.utc)),
    )
else:
    early_impulse_alerts = EarlyImpulseAlerts(_impulse_notifier, _impulse_chat_id,
        confirmation_only=True)
early_impulse_health = EarlyImpulseHealth(early_impulse_alerts.offer_health)

def _early_impulse_native_iv_values(stream_id, *, now_ns):
    # Read existing immutable cache values only; do not start IV runtime or
    # acquire the IV runtime lifecycle lock from an impulse snapshot.
    runtime = iv_skew_flip_runtime
    cache = runtime.broker_iv_cache if runtime is not None else None
    return cache.research_values(stream_id,now_ns=now_ns) if cache is not None else ()

early_impulse_shared_adapter = EarlyImpulseAutoRuntime(
    shared_index_market_data_runner,
    confirmation_only=True,
    on_signal=early_impulse_alerts.offer,
    native_iv_reader=_early_impulse_native_iv_values,
    alert_status=lambda: {**early_impulse_alerts.snapshot(), "health": early_impulse_health.snapshot()},
    session_open=lambda: _nse_market_is_open(datetime.now(timezone.utc)),
)
configure_shared_runner_adapter(early_impulse_shared_adapter)
configure_page_push_snapshot("early-impulse", early_impulse_page_snapshot)
iv_skew_flip_runtime: IVSkewFlipRuntime | None = None
_iv_default_on_migration_lock = threading.Lock()
_iv_skew_flip_runtime_lock = threading.RLock()
def _shared_runner_feed_snapshot() -> dict:
    """Read broker feed diagnostics from the sole Shared Runner owner."""
    runner_snapshot = shared_index_market_data_runner.health_snapshot()
    lifecycle = runner_snapshot.get("lifecycle", {}) if isinstance(runner_snapshot, dict) else {}
    feed = lifecycle.get("shared_websocket", {}) if isinstance(lifecycle, dict) else {}
    return dict(feed) if isinstance(feed, dict) else {}


configure_page_push_snapshot("weekly-swing", nifty200_scan_status)
configure_weekly_swing_page_push(
    lambda payload: publish_page_update("weekly-swing", "PATCH", payload)
)
def _scanner_page_push_runtime_health(runner_name, runner):
    """Read-only feed and runner health included in scanner reconnect/live frames."""
    try:
        common_feed = _shared_runner_feed_snapshot()
        feed_health = _summarize_primary_exchange_feed(common_feed)
        common_feed["age_seconds"] = feed_health["age_seconds"]
        common_feed["status"] = feed_health["status"]
        common_feed["exchange_freshness"] = feed_health["exchange_freshness"]
        return {
            "common_feed": common_feed,
            "runners": {runner_name: None if runner is None else runner.snapshot()},
        }
    except Exception:
        return {"common_feed": {"status": "UNAVAILABLE"}, "runners": {runner_name: None}}



async def _await_owned_recovery_step(function, *args):
    """Run one blocking recovery step off-loop, preserving shutdown ownership.

    Cancellation must not abandon a mutating worker: the lifespan waits for
    this recovery task before closing its resources. Do not retry while the
    previous operation is still running. The existing operation-level
    deadlines remain authoritative; no forced thread cancellation.
    """
    return await run_owned_blocking(function, *args, thread_name="embedded-owned-recovery")


async def _shared_index_market_data_recovery_loop() -> None:
    """Embedded owner delegates to the same recovery policy as the feed process."""
    await run_shared_index_recovery_loop(
        shared_index_market_data_runner,
        shared_index_lifecycle_worker,
        shared_index_observation_journal,
        app_logger=app_logger,
        owned_recovery_step=_await_owned_recovery_step,
        run_blocking_daemon=run_blocking_daemon,
        sleep=asyncio.sleep,
    )


def _iv_scanner_recovery_step() -> bool:
    """Reconcile a single IV owner without touching shared feed ownership."""
    global iv_skew_flip_runtime
    with _iv_skew_flip_runtime_lock:
        runtime = iv_skew_flip_runtime
        status = runtime.lifecycle_status() if runtime is not None else None
        if status == "RUNNING":
            return runtime.recover_dead_workers()
        if status == "STOPPING":
            # Startup rollback may have retained a slow but still-owned
            # resource. Retry only its existing cleanup, never replace it
            # before all producers/drains have retired.
            if runtime.stop().get("status") != "STOPPED":
                return False
            iv_skew_flip_runtime = None
        runner_health = shared_index_market_data_runner.readiness_snapshot()
        if not runner_health.get("enabled") or not runner_health.get("initial_option_bootstrap_done"):
            return False
        snapshot = _start_iv_skew_flip_runtime()
        return snapshot.get("status") == "RUNNING"


async def _iv_scanner_recovery_loop() -> None:
    """Retry a persisted IV Scanner ON state after transient startup failures.

    This loop never relaxes the
    instrument snapshot freshness/integrity checks. The IV scanner is permanently auto-enabled; no operator ON/OFF state exists.
    """
    retry_delay = 0.0
    max_retry_delay = 60.0
    while True:
        if retry_delay:
            await asyncio.sleep(retry_delay)
        try:
            # This persisted control read performs synchronous SQLAlchemy I/O.
            # Keep pool checkout/query latency off the ASGI event loop so a
            # saturated database cannot stall liveness, WebSockets, or feed tasks.
            iv_scanner_enabled = await run_blocking_daemon(
                _get_iv_scanner_enabled,
                thread_name="iv-scanner-control-state-read",
            )
            if not iv_scanner_enabled:
                retry_delay = 5.0
                continue
            # Both runtime snapshot and startup can acquire locks, join
            # workers or perform durable consumer registration. Never execute
            # them on the ASGI loop, and never abandon a mutating startup.
            if await _await_owned_recovery_step(_iv_scanner_recovery_step):
                app_logger.info("IV Scanner recovered successfully after startup retry")
            retry_delay = 5.0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app_logger.warning(
                "IV Scanner startup recovery failed; retrying in {:.1f}s: {}",
                retry_delay,
                exc,
            )
            retry_delay = min(max_retry_delay, max(5.0, retry_delay * 2.0))


async def _early_impulse_recovery_loop() -> None:
    """Auto-reconcile both isolated index consumers on the existing hub."""
    delay = 1.0
    while True:
        try:
            await run_universe_reconcile(early_impulse_shared_adapter)
            delay = 1.0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app_logger.warning("Early Impulse hub recovery failed: {}", exc)
            delay = min(60.0, max(5.0, delay * 2))
        await asyncio.sleep(delay)


async def _early_impulse_page_push_loop() -> None:
    """Coalesce public snapshots off the market-data callback and event loop."""
    previous = None
    last_sent = 0.0
    while True:
        try:
            payload = await asyncio.to_thread(early_impulse_page_snapshot)
            early_impulse_health.observe(payload["status"].get("indices", {}),
                market_open=_nse_market_is_open(datetime.now(timezone.utc)))
            view = (payload["status"], payload["history"])
            now = time_module.monotonic()
            heartbeat = 2.0 if payload["status"]["scanner_active"] else 8.0
            if view != previous or now - last_sent >= heartbeat:
                if publish_page_update("early-impulse", "PATCH", payload):
                    previous, last_sent = view, now
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            early_impulse_health.observe({}, market_open=_nse_market_is_open(datetime.now(timezone.utc)))
            app_logger.warning("Early Impulse page push unavailable: {}", exc)
        await asyncio.sleep(1.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    from app.market_data.feed_owner_lease import acquire_feed_owner_lease
    if settings.SHARED_INDEX_EXPORT_SNAPSHOT_PATH and not settings.SHARED_INDEX_OWNER_LOCK:
        raise RuntimeError("shared feed snapshot export requires an exclusive owner lock")
    acquire_feed_owner_lease(settings.SHARED_INDEX_OWNER_LOCK)
    global _dashboard_snapshot_task, _event_loop_lag_task
    global _contract_master_sync_task, _weekly_swing_refresh_task, _iv_scanner_recovery_task, iv_skew_flip_runtime, _shared_index_runner_task, _early_impulse_recovery_task
    global provider_quote_parity_store, provider_quote_parity_worker, shared_index_observation_journal
    app_logger.info(f"{settings.app_name} started successfully in {settings.environment} mode")
    if settings.PROVIDER_QUOTE_PARITY_ENABLED:
        parity_retention_days = settings.PROVIDER_QUOTE_PARITY_RETENTION_DAYS
        parity_queue_capacity = settings.PROVIDER_QUOTE_PARITY_QUEUE_CAPACITY
        if isinstance(parity_retention_days, bool) or not isinstance(parity_retention_days, int) or parity_retention_days < 1:
            raise ValueError("PROVIDER_QUOTE_PARITY_RETENTION_DAYS must be a positive integer")
        if isinstance(parity_queue_capacity, bool) or not isinstance(parity_queue_capacity, int) or parity_queue_capacity < 1:
            raise ValueError("PROVIDER_QUOTE_PARITY_QUEUE_CAPACITY must be a positive integer")
        provider_quote_parity_store = SQLiteQuoteParityStore(settings.PROVIDER_QUOTE_PARITY_DB)
        try:
            parity_cutoff_ns = time_module.time_ns() - parity_retention_days * 24 * 60 * 60 * 1_000_000_000
            provider_quote_parity_store.prune_before(cutoff_utc_ns=parity_cutoff_ns)
            provider_quote_parity_worker = BoundedQuoteParityWorker(
                provider_quote_parity_store,
                capacity=parity_queue_capacity,
            )
            provider_quote_parity_worker.start()
        except Exception:
            provider_quote_parity_store.close()
            provider_quote_parity_store = None
            provider_quote_parity_worker = None
            raise
        configure_provider_quote_parity_store(provider_quote_parity_store)
        configure_provider_quote_parity_worker(provider_quote_parity_worker)
    else:
        configure_provider_quote_parity_store(None)
        configure_provider_quote_parity_worker(None)
    # Runtime startup no longer imports or recovers retired legacy strategy jobs.
    from app.brokers.real_owner_state import reconcile_owner_state_on_startup
    # Broker adapter sessions are process-local and are not restored across
    # restarts. Never trust a persisted connected flag after process startup.
    with SessionLocal() as owner_state_db:
        reconcile_owner_state_on_startup(owner_state_db)
    if settings.SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED:
        shared_index_observation_journal = create_shared_index_observation_journal(
            settings, external_replay_enabled=bool(settings.SHARED_INDEX_EXPORT_SNAPSHOT_PATH),
            embedded_live_only=not bool(settings.SHARED_INDEX_EXPORT_SNAPSHOT_PATH),
        )
        # Keep the ASGI control plane alive if durable recorder startup fails.
        # The serialized recovery owner retries the same fenced journal;
        # no volatile ACKs or additional broker sockets are authorized.
        from app.market_data.shared_index_recovery_controller import start_shared_index_recorder_isolated
        start_shared_index_recorder_isolated(shared_index_observation_journal, app_logger=app_logger)
    else:
        shared_index_observation_journal = None
    # A single market-data WebSocket owner is permitted in production:
    # SharedIndexMarketDataRunner for NIFTY/BANKNIFTY only. The isolated
    # Shoonya supervisor is deliberately not started by application lifespan.
    # IV Skew Flip may run only as a read-only consumer of records already
    # published by SharedIndexMarketDataRunner. It must never create a broker
    # WebSocket manager or register its own spot, option, or futures subscriptions.
    # Shared Index Market Data is data-only and isolated: no strategy signals or orders.
    if _shared_index_runner_task is None:
        _shared_index_runner_task = asyncio.create_task(_shared_index_market_data_recovery_loop())
    if _iv_scanner_recovery_task is None:
        _iv_scanner_recovery_task = asyncio.create_task(_iv_scanner_recovery_loop())
    if _early_impulse_recovery_task is None:
        early_impulse_alerts.start()
        await asyncio.to_thread(early_impulse_shared_adapter.start)
        _early_impulse_recovery_task = asyncio.create_task(_early_impulse_recovery_loop())
    early_impulse_page_push_task = asyncio.create_task(_early_impulse_page_push_loop())
    if _weekly_swing_refresh_task is None:
        _weekly_swing_refresh_task = asyncio.create_task(weekly_swing_daily_refresh_loop())
    # IV market data is consumed exclusively from Shared Runner records; no
    # independent broker snapshot poller or instrument-master download is started.
    if settings.BACKTESTING_ENABLED and settings.BACKTEST_CONTRACT_MASTER_AUTO_SYNC and _contract_master_sync_task is None:
        _contract_master_sync_task = asyncio.create_task(_contract_master_sync_loop())
    _dashboard_snapshot_task = asyncio.create_task(_dashboard_snapshot_publisher_loop())
    _event_loop_lag_task = asyncio.create_task(event_loop_lag_monitor.run())
    feed_process_publisher = None
    if settings.SHARED_INDEX_EXPORT_SNAPSHOT_PATH:
        try:
            from app.market_data.shared_index_process_snapshot import FeedProcessSnapshotPublisher, validate_snapshot_destination
            journal_path = settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB
            validate_snapshot_destination(settings.SHARED_INDEX_EXPORT_SNAPSHOT_PATH, protected_paths=(
                settings.SHARED_INDEX_OWNER_LOCK, journal_path, str(journal_path) + ".spool",
            ))
            feed_process_publisher = FeedProcessSnapshotPublisher(
                shared_index_market_data_runner, settings.SHARED_INDEX_EXPORT_SNAPSHOT_PATH,
                logger=app_logger, journal=shared_index_observation_journal,
            )
            feed_process_publisher.start()
        except Exception:
            app_logger.exception("Optional shared feed shadow snapshot publisher could not start")
    vptx_publisher = None
    positioning_options = None
    configure_vptx_live_generation(lambda: None)
    # The systemd runtime directory opts in the production exporter. It is
    # absent in ordinary test/dev lifespans. Never make startup depend on it.
    if VPTX_FEED_PATH.parent.is_dir():
        try:
            vptx_publisher = SharedTapePublisher(
                shared_index_market_data_runner,
                journal_path=settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB if shared_index_observation_journal is not None else None,
            )
            configure_vptx_live_generation(lambda: vptx_publisher.generation)
            vptx_publisher.start()
        except Exception:
            app_logger.exception("Optional VPT-X publisher could not start")
        if vptx_publisher is not None:
            try:
                positioning_options = OptionProjectionPublisher(
                    lambda: iv_skew_flip_runtime, lambda: vptx_publisher.generation)
                positioning_options.start()
            except Exception:
                app_logger.exception("Optional positioning option exporter could not start")
    if settings.VMI_ENABLED:
        try:
            get_vmi_worker().start()
        except Exception:
            app_logger.exception("Optional VMI worker could not start")
    try:
        yield
    finally:
        if settings.VMI_ENABLED:
            try:
                await shutdown_vmi_runtime(timeout_seconds=3.0)
            except Exception:
                app_logger.exception("VMI worker shutdown failed")
        early_impulse_page_push_task.cancel()
        await asyncio.gather(early_impulse_page_push_task, return_exceptions=True)
        if _early_impulse_recovery_task is not None:
            _early_impulse_recovery_task.cancel()
            await asyncio.gather(_early_impulse_recovery_task, return_exceptions=True)
            _early_impulse_recovery_task = None
        try:
            await asyncio.to_thread(early_impulse_shared_adapter.stop)
        except Exception:
            app_logger.exception("Early Impulse hub consumer shutdown failed")
        finally:
            await asyncio.to_thread(early_impulse_alerts.stop)
        if feed_process_publisher is not None:
            if not await asyncio.to_thread(feed_process_publisher.stop):
                app_logger.warning("Shared feed snapshot publisher did not retire within its shutdown budget")
        if positioning_options is not None:
            positioning_options.stop()
        if vptx_publisher is not None:
            vptx_publisher.stop()
            configure_vptx_live_generation(lambda: None)
        # Close admission first: recovery must not recreate the IV runtime or
        # shared runner while application shutdown is in progress.
        if _dashboard_snapshot_task is not None:
            _dashboard_snapshot_task.cancel()
        if _event_loop_lag_task is not None:
            _event_loop_lag_task.cancel()
        for task in (_dashboard_snapshot_task, _event_loop_lag_task, _contract_master_sync_task, _weekly_swing_refresh_task, _iv_scanner_recovery_task):
            if task is not None:
                task.cancel()
        # An IV recovery worker can be attaching a durable consumer. Wait for
        # its cancellation barrier before asking the Shared Runner to stop.
        if _iv_scanner_recovery_task is not None:
            await asyncio.gather(_iv_scanner_recovery_task, return_exceptions=True)
        if _shared_index_runner_task is not None:
            _shared_index_runner_task.cancel()
        shutdown_tasks = tuple(
            task
            for task in (
                _dashboard_snapshot_task,
                _event_loop_lag_task,
                _contract_master_sync_task,
                _weekly_swing_refresh_task,
                _iv_scanner_recovery_task,
                _shared_index_runner_task,
            )
            if task is not None
        )
        if shutdown_tasks:
            # Await all cancelled background tasks concurrently. Sequential
            # awaits can add each runner's cleanup timeout and exceed systemd's
            # 30s service stop deadline.
            results = await asyncio.gather(*shutdown_tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                    app_logger.error("Background task shutdown failed: %s", result)
        # Recovery tasks and the shared-runner loop have now been cancelled
        # and awaited. Stop IV consumers before closing their process-wide source.
        if iv_skew_flip_runtime is not None:
            try:
                iv_stop_state = iv_skew_flip_runtime.stop()
                if isinstance(iv_stop_state, dict) and iv_stop_state.get("status") not in {"STOPPED", None}:
                    app_logger.warning(
                        "IV runtime did not report a clean STOPPED state during shutdown: %s",
                        iv_stop_state.get("status"),
                    )
            except Exception:
                app_logger.exception("IV runtime shutdown failed")
            finally:
                iv_skew_flip_runtime = None
        # Scanner producers are stopped; drain the browser page-push writer
        # before application shutdown so its daemon thread cannot outlive the
        # ASGI lifespan or lose accepted journal work.
        try:
            await asyncio.to_thread(close_page_push_publisher, 8.0)
        except Exception:
            app_logger.exception("Scanner page push publisher shutdown failed")
        # The runner has stopped and no more observations can be admitted; drain
        # the durable journal before closing its SQLite shard handles.
        if shared_index_observation_journal is not None:
            try:
                # Allow the durable spool and SQLite writer to drain within
                # systemd's 120-second stop budget.
                await asyncio.to_thread(shared_index_observation_journal.close, timeout=90.0)
            except Exception:
                app_logger.exception("Shared index observation journal shutdown failed")
            shared_index_observation_journal = None
        # SharedIndexMarketDataRunner.stop() runs in the recovery task's finally.
        # It only detaches its three consumers; the application lifespan is the
        # sole owner allowed to close the process-wide broker manager.
        try:
            from app.market_data.common_strategy_feed import close_shared_common_manager
            close_shared_common_manager()
        except Exception:
            app_logger.exception("Shared common WebSocket manager shutdown failed")
        # Broker adapters own authenticated provider sessions in process memory.
        # Drain them before shutdown completes; failures are logged per provider
        # and must not prevent the remaining sessions or market-data runners closing.
        for broker_name, error in broker_sessions.disconnect_all():
            app_logger.error("Broker session shutdown failed for %s: %s", broker_name, error)
        _dashboard_snapshot_task = None
        _event_loop_lag_task = None
        _contract_master_sync_task = None
        _weekly_swing_refresh_task = None
        _iv_scanner_recovery_task = None
        _shared_index_runner_task = None
        parity_worker_stopped = True
        if provider_quote_parity_worker is not None:
            parity_worker_stopped = provider_quote_parity_worker.stop(drain=True, timeout_seconds=2.0)
            if not parity_worker_stopped:
                app_logger.error("Provider quote parity worker did not stop within shutdown budget; leaving SQLite handle open")
            provider_quote_parity_worker = None
            configure_provider_quote_parity_worker(None)
        if provider_quote_parity_store is not None and parity_worker_stopped:
            provider_quote_parity_store.close()
            provider_quote_parity_store = None
            configure_provider_quote_parity_store(None)
        if backtest_download_manager is not None:
            backtest_download_manager.close()
        if backtest_status_store is not None:
            backtest_status_store.close()
        if universal_result_ledger is not None:
            universal_result_ledger.close()

# 10 Hz bounded sampling reveals sub-second loop stalls without a busy loop.
event_loop_lag_monitor = EventLoopLagMonitor(interval_seconds=0.1)

app = FastAPI(title=settings.app_name, version="0.1.0", debug=settings.debug, lifespan=lifespan)


@app.middleware("http")
async def database_checkout_owner_middleware(request: Request, call_next):
    """Attach a bounded API-group label; never retain user-supplied path identifiers."""
    parts = [part for part in request.url.path.split("/") if part]
    safe_parts = []
    for part in parts[:3]:
        if part.isdigit() or len(part) > 32:
            safe_parts.append(":dynamic")
        else:
            safe_parts.append("".join(ch for ch in part if ch.isalnum() or ch in "-_")[:32])
    owner = f"http:{request.method.upper()}:/{'/'.join(safe_parts)}"[:96]
    token = set_database_owner(owner)
    try:
        return await call_next(request)
    finally:
        reset_database_owner(token)
runtime_admission = RuntimeAdmission({
    "http": settings.API_HTTP_MAX_INFLIGHT,
    "readiness": settings.API_READINESS_MAX_INFLIGHT,
    "liveness": settings.API_LIVENESS_MAX_INFLIGHT,
    "dashboard_ws": settings.API_DASHBOARD_WS_MAX_CLIENTS,
    "page_ws": settings.API_PAGE_WS_MAX_CLIENTS,
    "other_ws": settings.API_OTHER_WS_MAX_CLIENTS,
})
_dashboard_read_executor = BoundedReadExecutor("dashboard", 1)
_health_read_executor = BoundedReadExecutor("readiness", 2)
app.add_middleware(RuntimeAdmissionMiddleware, admission=runtime_admission)
app.add_middleware(
    CORSMiddleware,
    allow_origin_regex=r"https://([a-z0-9-]+\.)?vercel\.app$|http://localhost(:\d+)?$|http://127\.0\.0\.1(:\d+)?$",
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_exception_handler(TradingAppException, trading_exception_handler)
app.add_exception_handler(Exception, global_exception_handler)

app.include_router(brokers_router)
app.include_router(arbitrage_router)
app.include_router(instruments_router)
app.include_router(market_data_router)
app.include_router(provider_quote_parity_router)
app.include_router(weekly_swing_scanner_router)
app.include_router(alert_router)
if settings.BACKTESTING_ENABLED:
    app.include_router(create_replay_router(settings.BACKTEST_DATA_DB))
app.include_router(page_push_websocket_router)
app.include_router(intelligence_router)
app.include_router(vmi_router)
app.include_router(early_impulse_router)
app.include_router(vpt_x_reversal_router)
app.include_router(positioning_router)
# Durable backtesting-download status is kept in its own SQLite file so API
# requests never depend on an in-memory status object. The path can be
# overridden for deployments through the BACKTEST_STATUS_DB environment var.
backtest_status_store = None
backtest_download_manager = None
universal_result_ledger = None
if settings.BACKTESTING_ENABLED:
    BACKTEST_STATUS_DB = Path(settings.BACKTEST_STATUS_DB)
    BACKTEST_STATUS_DB.parent.mkdir(parents=True, exist_ok=True)
    backtest_status_store = HistoricalDownloadStatusStore(str(BACKTEST_STATUS_DB))
    app.include_router(create_download_status_router(backtest_status_store))

    universal_result_ledger = create_universal_ledger(settings.BACKTEST_RESULT_LEDGER_DB)
    universal_result_service = UniversalResultService(universal_result_ledger)
    app.include_router(create_universal_result_router(universal_result_service))

BROKER_SETTINGS_FILE = Path(__file__).resolve().parents[2] / "web" / "dashboard" / "broker.html"


@app.get("/dashboard/broker", include_in_schema=False)
def broker_settings():
    """Serve the authenticated user's broker settings page."""
    html = BROKER_SETTINGS_FILE.read_text(encoding="utf-8")
    return HTMLResponse(content=html, media_type="text/html")


# Browser clients are owned exclusively by the ASGI event loop.
_dashboard_clients: set[WebSocket] = set()
_dashboard_stream_telemetry = DashboardStreamTelemetry()


@dashboard_responses.route(app, "/api/v1/dashboard/operations")
@cached_snapshot(ttl_seconds=1.0, max_stale_seconds=4.0, encode_http=True)
def dashboard_operations():
    """Single process-wide, bounded in-memory telemetry; no DB or broker I/O."""
    started_at = datetime.now(IST)
    shared = shared_index_market_data_runner.health_snapshot(lightweight_transport=True)
    common = shared.get("lifecycle", {}).get("shared_websocket", {})
    runtime = iv_skew_flip_runtime
    iv = runtime.dashboard_health(shared) if runtime is not None else {"health": {"status": "NOT_INITIALIZED"}}
    spots = shared_index_market_data_runner.dashboard_spot_snapshot()
    sampled = datetime.now(IST)
    market_open = _nse_market_is_open(sampled)
    overview = build_dashboard_market_overview(spots, sampled)
    # Keep a compact dashboard contract, not the full diagnostic snapshot.
    shared = {key: shared[key] for key in (
        "runner", "checked_at", "enabled", "started_at", "last_error",
        "initial_option_bootstrap_done", "option_expiry_selection", "spot_freshness",
        "option_bootstrap", "state", "lifecycle", "latest_spots", "feed_health_by_group",
        "live_data_ready", "core_market_data_ready", "option_quote_coverage",
        "readiness_reason", "readiness", "event_transport", "pipeline_observability",
    ) if key in shared}
    shared["state"] = {key: shared.get("state", {}).get(key) for key in ("accepted_ticks", "max_age_seconds")}
    shared["lifecycle"] = {"shared_websocket": {key: common[key] for key in (
        "active_instruments", "socket_groups", "connected_groups", "required_socket_groups",
        "required_socket_group_count", "missing_socket_groups", "disconnected_groups",
        "routing_assignments_current", "unassigned_instruments", "stale_assignment_count",
        "broker_session_accounting", "subscription_counts_by_group", "subscription_consumers_by_group",
        "last_connect_failure", "last_socket_failure", "retired_transport_count",
        "broker_cooldown_remaining_seconds", "failure_recovery_groups", "transport_close_timed_out_groups",
        "socket_health_by_group", "socket_delivery_progress_by_group",
        "max_socket_sessions", "delivery_errors", "normalizer_errors",
        "runtime_started_at", "ticks_received", "consumers",
    ) if key in common}}
    shared["event_transport"] = {"lanes": {
        lane: {key: values.get(key) for key in ("status", "queue_depth", "handler_errors")}
        for lane, values in shared.get("event_transport", {}).get("lanes", {}).items()
    }}
    return {
        "schema_version": 1,
        "checked_at": started_at.isoformat(),
        "overview": overview,
        "runtime_feed": dashboard_exchange_health(common, sampled, market_open),
        "shared_runner": shared,
        "iv_runner": iv,
        "live_orders": "OFF",
    }


def _build_dashboard_snapshot_payload() -> dict:
    """Publish one shared operations sample to all browser clients."""
    try:
        operations = dashboard_operations()
    except Exception as exc:
        # An unavailable data snapshot must not terminate the transport heartbeat.
        operations = {"schema_version": 1, "status": "UNAVAILABLE", "error_type": type(exc).__name__}
    return {
        "type": "dashboard_snapshot",
        "operations": operations,
        "timestamp": datetime.now(IST).isoformat(),
        "integration": {
            "transport": "server-websocket",
            "broker_socket_per_browser": False,
        },
        "live_orders": "OFF",
    }


def _build_dashboard_snapshot_frame() -> tuple[str, float, float, int]:
    """Build and serialize one dashboard frame once for every connected browser."""
    build_started = time_module.monotonic()
    payload = _build_dashboard_snapshot_payload()
    build_seconds = time_module.monotonic() - build_started
    serialization_started = time_module.monotonic()
    # Match Starlette WebSocket.send_json defaults while avoiding one JSON dump
    # per browser connection. Serialization runs in the publisher worker thread.
    try:
        serialized = json.dumps(
            payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        )
    except (ValueError, TypeError):
        payload["operations"] = {"schema_version": 1, "status": "UNAVAILABLE", "error_type": "INVALID_TELEMETRY"}
        serialized = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    serialization_seconds = time_module.monotonic() - serialization_started
    payload_bytes = len(serialized.encode("utf-8"))
    if payload_bytes > 2 * 1024 * 1024:
        raise ValueError("dashboard frame exceeds byte budget")
    return serialized, build_seconds, serialization_seconds, payload_bytes


async def _send_dashboard_snapshot(client: WebSocket, payload: str) -> bool:
    """Bound each client's send time; a slow browser cannot stall other viewers."""
    started = time_module.monotonic()
    try:
        await asyncio.wait_for(client.send_text(payload), timeout=0.75)
        _dashboard_stream_telemetry.record_client_send(
            success=True, duration_seconds=time_module.monotonic() - started
        )
        return True
    except Exception:
        _dashboard_stream_telemetry.record_client_send(
            success=False, duration_seconds=time_module.monotonic() - started
        )
        _dashboard_clients.discard(client)
        try:
            await asyncio.wait_for(client.close(code=1013, reason="dashboard consumer too slow"), timeout=0.25)
        except Exception:
            pass
        return False


async def _dashboard_snapshot_publisher_loop() -> None:
    """Compute once per process, fan out once, and retain bounded health metrics."""
    while True:
        started = time_module.monotonic()
        build_seconds = 0.0
        build_dispatch_wait_seconds = 0.0
        serialization_seconds = 0.0
        payload_bytes = 0
        fanout_seconds = 0.0
        client_count = len(_dashboard_clients)
        sent_count = 0
        failed_count = 0
        try:
            if client_count:
                dispatch_started = time_module.monotonic()
                payload, build_seconds, serialization_seconds, payload_bytes = (
                    await _dashboard_read_executor.run(_build_dashboard_snapshot_frame, timeout=3.0)
                )
                # The function reports only time spent executing build/JSON work.
                # The residual await time estimates queueing/scheduling delay before
                # the default executor starts the task; this helps distinguish a
                # slow snapshot from thread-pool starvation without private APIs.
                build_dispatch_wait_seconds = max(
                    0.0,
                    time_module.monotonic() - dispatch_started
                    - build_seconds - serialization_seconds,
                )
                clients = tuple(_dashboard_clients)
                client_count = len(clients)
                if clients:
                    fanout_started = time_module.monotonic()
                    results = await asyncio.gather(
                        *(_send_dashboard_snapshot(client, payload) for client in clients),
                        return_exceptions=True,
                    )
                    fanout_seconds = time_module.monotonic() - fanout_started
                    sent_count = sum(result is True for result in results)
                    failed_count = len(results) - sent_count
            cycle_seconds = time_module.monotonic() - started
            _dashboard_stream_telemetry.record_publish(
                client_count=client_count,
                sent_count=sent_count,
                failed_count=failed_count,
                build_seconds=build_seconds,
                build_dispatch_wait_seconds=build_dispatch_wait_seconds,
                fanout_seconds=fanout_seconds,
                serialization_seconds=serialization_seconds,
                payload_bytes=payload_bytes,
                cycle_seconds=cycle_seconds,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            cycle_seconds = time_module.monotonic() - started
            _dashboard_stream_telemetry.record_publish(
                client_count=client_count,
                sent_count=sent_count,
                failed_count=max(failed_count, client_count),
                build_seconds=build_seconds,
                fanout_seconds=fanout_seconds,
                serialization_seconds=serialization_seconds,
                payload_bytes=payload_bytes,
                cycle_seconds=cycle_seconds,
                error_type=type(exc).__name__,
            )
            app_logger.warning("Dashboard snapshot publish failed: %s", exc)
        elapsed = time_module.monotonic() - started
        await asyncio.sleep(max(0.05, 1.0 - elapsed))


@app.websocket("/ws/dashboard")
async def dashboard_websocket(websocket: WebSocket):
    """Subscribe a browser to the process-wide dashboard snapshot stream."""
    await websocket.accept()
    _dashboard_clients.add(websocket)
    try:
        # Clients are receive-only. The shared publisher owns all snapshot work
        # and sends one bounded latest snapshot to every connected browser.
        # This read-only endpoint has no application commands. Reject any
        # message instead of allowing a busy receive loop. Protocol ping/pong
        # is handled by the ASGI server.
        message = await websocket.receive()
        if message.get("type") == "websocket.receive":
            await asyncio.wait_for(websocket.close(code=1008), timeout=.25)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        app_logger.debug("Dashboard WebSocket client disconnected: %s", exc)
    finally:
        _dashboard_clients.discard(websocket)
        try:
            await asyncio.wait_for(websocket.close(), timeout=.25)
        except Exception:
            pass


_iv_scanner_recovery_task: asyncio.Task | None = None
_shared_index_runner_task: asyncio.Task | None = None
_early_impulse_recovery_task: asyncio.Task | None = None
_weekly_swing_refresh_task: asyncio.Task | None = None
_contract_master_sync_task: asyncio.Task | None = None
IST = ZoneInfo("Asia/Kolkata")
def _sync_contract_master_snapshot(database_path: str, snapshot_date):
    catalog = ContractMasterCatalog(database_path)
    try:
        syncer = DailyContractMasterSync(catalog)
        return syncer.sync(snapshot_date=snapshot_date)
    finally:
        catalog.close()


async def _contract_master_sync_loop() -> None:
    interval = max(3600, settings.BACKTEST_CONTRACT_MASTER_SYNC_INTERVAL_SECONDS)
    app_logger.info(f"Contract-master auto-sync started: every {interval}s")
    while True:
        try:
            now = datetime.now(IST)
            result = await asyncio.to_thread(
                _sync_contract_master_snapshot,
                settings.BACKTEST_CONTRACT_DB,
                now.date(),
            )
            if result.skipped:
                app_logger.debug(f"Contract-master snapshot already present for {result.snapshot_date}")
            else:
                app_logger.info(f"Contract-master snapshot saved: {result.snapshot_date} ({result.records} stock futures)")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app_logger.error(f"Contract-master auto-sync failed: {exc}")
        await asyncio.sleep(interval)


APP_UPDATE_MANIFEST = Path(__file__).resolve().parent / "app_update_manifest.json"

@app.get("/api/v1/app/update")
def app_update():
    """Public Android update metadata. Release automation writes the manifest after publishing."""
    payload = {
        "platform": "android",
        "version_code": settings.APP_UPDATE_VERSION_CODE,
        "version_name": settings.APP_UPDATE_VERSION_NAME,
        "release_notes": settings.APP_UPDATE_NOTES,
        "apk_url": settings.APP_UPDATE_APK_URL,
        "sha256": settings.APP_UPDATE_SHA256,
        "mandatory": settings.APP_UPDATE_MANDATORY,
    }
    if APP_UPDATE_MANIFEST.exists():
        try:
            payload.update(json.loads(APP_UPDATE_MANIFEST.read_text(encoding="utf-8")))
        except (OSError, ValueError) as exc:
            app_logger.warning("Android update manifest could not be read: %s", exc)
    return payload


STRATEGY_WORKSPACES = []

@app.get("/api/v1/app/strategies")
def app_strategies():
    """Backend-owned strategy workspace registry used by Web and Android."""
    return {"strategies": STRATEGY_WORKSPACES}


@app.get("/api/v1/app/strategies/{strategy_id}/workspace")
def app_strategy_workspace(strategy_id: str):
    for workspace in STRATEGY_WORKSPACES:
        if workspace["id"] == strategy_id:
            return {"status": "success", "workspace": workspace}
    raise HTTPException(status_code=404, detail=f"Strategy workspace not found: {strategy_id}")


@app.get("/")
def root():
    return {"message": "Algo Trading Platform is running", "environment": settings.environment, "version": "0.1.0"}


def _summarize_primary_exchange_feed(common_feed: dict) -> dict:
    """Summarize NSE/NFO tick freshness without allowing unrelated exchanges to mask gaps."""
    raw_ages = common_feed.get("last_exchange_tick_received_age_seconds_by_exchange_type")
    raw_ages = raw_ages if isinstance(raw_ages, dict) else {}
    exchange_freshness = {}
    for exchange_type, exchange_name in ((1, "NSE"), (2, "NFO")):
        raw_age = raw_ages.get(str(exchange_type), raw_ages.get(exchange_type))
        try:
            age = float(raw_age) if raw_age is not None else None
        except (TypeError, ValueError, OverflowError):
            age = None
        if age is not None and (not math.isfinite(age) or age < 0):
            age = None
        exchange_freshness[exchange_name] = {
            "exchange_type": exchange_type,
            "age_seconds": age,
            "status": "NO_DATA" if age is None else "STALE" if age > 5.0 else "LIVE",
        }

    primary_ages = [
        item["age_seconds"] for item in exchange_freshness.values()
        if item["age_seconds"] is not None
    ]
    feed_age_seconds = max(primary_ages) if primary_ages else None
    unconnected = common_feed.get("unconnected_required_groups") or []
    missing_groups = common_feed.get("missing_socket_groups") or []
    if unconnected or missing_groups:
        status = "DISCONNECTED"
    elif any(item["status"] == "STALE" for item in exchange_freshness.values()):
        status = "STALE"
    elif any(item["status"] == "NO_DATA" for item in exchange_freshness.values()):
        status = (
            "WAITING_FOR_TICKS"
            if int(common_feed.get("ticks_received") or 0) == 0
            else "WAITING_FOR_PRIMARY_EXCHANGE_TICKS"
        )
    else:
        status = "LIVE"
    return {
        "status": status,
        "age_seconds": feed_age_seconds,
        "exchange_freshness": exchange_freshness,
    }


@runtime_diagnostics_responses.route(app, "/api/v1/market-data/runtime/health")
@cached_snapshot(ttl_seconds=5.0, max_stale_seconds=20.0, encode_http=True)
def market_data_runtime_health():
    """Expose only the Shared Runner's NIFTY/BANKNIFTY market-data feed."""
    runner_snapshot = shared_index_market_data_runner.snapshot()
    lifecycle = runner_snapshot.get("lifecycle", {}) if isinstance(runner_snapshot, dict) else {}
    common_feed = lifecycle.get("shared_websocket", {}) if isinstance(lifecycle, dict) else {}
    if not isinstance(common_feed, dict):
        common_feed = {}
    common_feed = dict(common_feed)
    common_feed["owner"] = "SharedIndexMarketDataRunner"
    common_feed["universe"] = ["NIFTY", "BANKNIFTY"]
    runtime = iv_skew_flip_runtime
    iv_health = runtime.dashboard_health(runner_snapshot) if runtime is not None else {"health": {"status": "NOT_INITIALIZED"}}
    return {
        "status": "ok",
        "server_timestamp": datetime.now(ZoneInfo("Asia/Kolkata")).isoformat(),
        "common_feed": common_feed,
        "event_loop": event_loop_lag_monitor.snapshot(),
        "dashboard_stream": _dashboard_stream_telemetry.snapshot(),
        "runners": {
            "shared_index_market_data": runner_snapshot,
            "iv_skew_flip": iv_health,
        },
        "live_orders": "OFF",
    }


@app.get("/api/v1/diagnostics/errors")
def runtime_diagnostic_errors(limit: int = 50):
    """Return real backend/feed/runtime errors captured since process start."""
    return {"status": "ok", "errors": runtime_diagnostics.snapshot(limit=limit), "count": len(runtime_diagnostics.snapshot(limit=1000))}


def _get_iv_scanner_enabled() -> bool:
    """IV scanner is always enabled; repair any legacy OFF row on read."""
    with _iv_default_on_migration_lock:
        with SessionLocal() as db:
            marker = db.query(IVScannerControlMigration).filter_by(
                migration_key="iv_scanner_default_on_2026_11"
            ).one_or_none()
            setting = db.get(IVScannerControl, 1)
            changed = False
            if setting is None:
                setting = IVScannerControl(id=1, enabled=True)
                db.add(setting)
                changed = True
            elif not setting.enabled:
                setting.enabled = True
                setting.updated_at = datetime.now(timezone.utc)
                changed = True
            if marker is None:
                db.add(IVScannerControlMigration(
                    id=1, migration_key="iv_scanner_default_on_2026_11"
                ))
                changed = True
            if changed:
                db.commit()
            return True


def _configured_durable_iv_attachment_factory():
    """Explicitly opt in to isolated, schema-verified native IV spool writes.

    Disabled by default. The operator must provision the isolated spool
    directory and migrate the destination schema before setting the flag.
    Never auto-migrate or create an alternate destination during startup.
    """
    if environ.get("IV_DURABLE_SPOOL_ENABLED", "").strip() != "1":
        return None
    from app.scanner.iv_skew_flip.spool_attachment import prepare_attachment

    database = engine.url.database
    if engine.url.get_backend_name() != "sqlite" or not database:
        raise RuntimeError("IV_SPOOL_REQUIRES_SQLITE_DESTINATION")
    database_path = Path(database).resolve(strict=True)
    spool_directory = Path(
        environ.get("IV_DURABLE_SPOOL_DIR", "/var/lib/algo-native-iv-spool")
    ).resolve(strict=True)
    if not spool_directory.is_dir():
        raise RuntimeError("IV_SPOOL_DIRECTORY_MISSING")

    def factory(symbol, sampler):
        if symbol not in {"NIFTY", "BANKNIFTY"}:
            raise RuntimeError("IV_SPOOL_UNSUPPORTED_SYMBOL")
        return prepare_attachment(
            sampler=sampler,
            session_factory=SessionLocal,
            database=database_path,
            spool_path=spool_directory / f"{symbol.lower()}-native-iv.sqlite3",
            process_isolation=True,
        )

    return factory


def _iv_alert_persistence_path():
    """Independent pending-write DB; never use a live main DB as the spool."""
    database = engine.url.database
    if engine.url.get_backend_name() != "sqlite" or not database or database == ":memory:":
        return None  # isolated/in-memory test and non-VPS configurations
    directory = (Path(environ.get("IV_DURABLE_SPOOL_DIR", "/var/lib/algo-native-iv-spool"))
                 if environ.get("IV_DURABLE_SPOOL_ENABLED", "").strip() == "1"
                 else Path(database).resolve().parent)
    path = directory.resolve() / "iv-alert-pending-writes.sqlite3"
    if (path.resolve() == Path(database).resolve()
            or (path.exists() and Path(database).exists() and path.samefile(database))):
        raise RuntimeError("IV_ALERT_SPOOL_DATABASE_ALIAS")
    return str(path)


def _start_iv_skew_flip_runtime():
    global iv_skew_flip_runtime
    runner_health = shared_index_market_data_runner.health_snapshot()
    if not runner_health.get("enabled") or not runner_health.get("initial_option_bootstrap_done"):
        raise RuntimeError("IV Scanner waits for the Shared Index Runner NIFTY/BANKNIFTY spot and option feed to become ready")
    # Serialize start/stop requests so simultaneous UI/API requests cannot
    # create duplicate IV consumers or publish a half-started runtime.
    with _iv_skew_flip_runtime_lock:
        if iv_skew_flip_runtime is not None:
            existing = iv_skew_flip_runtime.snapshot()
            if existing.get("status") == "STOPPING":
                # A timed-out shutdown still owns feed/socket resources. Never
                # report ON or create a second consumer until that worker exits.
                raise RuntimeError(
                    "IV Scanner is still STOPPING; retry ON after shutdown completes"
                )
            if existing.get("status") == "RUNNING":
                return existing
            # A fully stopped runtime may remain registered after an interrupted
            # transition. Clear it before constructing the next isolated runtime.
            iv_skew_flip_runtime = None
        # IV uses only the instrument rows already loaded by Shared Runner.
        # It cannot start an independent instrument-master preparation path.
        runner_health = shared_index_market_data_runner.health_snapshot()
        if not runner_health.get("enabled") or not runner_health.get("initial_option_bootstrap_done"):
            raise RuntimeError("SHARED_RUNNER_NOT_READY: IV requires the published shared option universe")
        # Heavyweight pressure is a separately controlled, optional signal family.
        # Keep it OFF here: IV's shared-runner attachment must not add NSE cash
        # subscriptions or expand the locked spot/options/futures token universe.
        equity_baskets = {}
        equity_pressure_error = "DISABLED_BY_SCOPE: heavyweight pressure activation remains OFF"
        # IV consumes runner-published records; it never registers a broker WebSocket consumer.
        iv_feed_manager = None
        runtime = IVSkewFlipRuntime(
            instrument_master=instrument_master,
            # Universe/early-move refresh is bounded at the supported 3s
            # cadence; one-second OI sampler and 60s signal evaluation remain
            # independent and retain their existing semantics.
            refresh_seconds=3.0,
            equity_pressure_enabled=bool(equity_baskets),
            equity_baskets=equity_baskets,
            equity_pressure_unavailable_reason=equity_pressure_error,
            feed_manager=iv_feed_manager,
            shared_runner=shared_index_market_data_runner,
            close_feed_manager=False,
            broker_iv_cache=AngelOneBrokerIVCache(
                client=MarketDataClient(),
                capture_sink=configured_history_sink(settings.IV_NATIVE_HISTORY_DIR),
                session_policy=NSEFnoSessionPolicy(),
                enforce_live_max_age=True,
            ),
            model_iv_lane=configured_model_iv_lane(settings),
            # Live IV uses accepted in-memory Shared Runner observations.
            # Historical tick recording stays mandatory, but no automatically
            # started historical replay/checkpoint worker feeds live signals.
            observation_journal=None,
            durable_iv_attachment_factory=_configured_durable_iv_attachment_factory(),
            oi_memory_path=settings.IV_OI_MEMORY_PATH,
            alert_persistence_path=_iv_alert_persistence_path(),
        )
        runtime.set_page_update_callback(
            lambda snapshot: publish_page_update("iv-skew-flip", "PATCH", {
                **_iv_page_runtime_payload(snapshot, include_diagnostics=False),
                "page_push_publisher": page_push_publisher_snapshot(),
            })
        )
        try:
            snapshot = runtime.start()
        except Exception:
            # Keep ownership if rollback could not release a partially
            # registered shared-feed consumer; OFF can retry cleanup.
            cleanup = runtime.stop()
            if cleanup.get("status") != "STOPPED":
                iv_skew_flip_runtime = runtime
            raise
        iv_skew_flip_runtime = runtime
        return snapshot


def _stop_iv_skew_flip_runtime():
    global iv_skew_flip_runtime
    with _iv_skew_flip_runtime_lock:
        if iv_skew_flip_runtime is None:
            return {"status": "STOPPED", "consumer": "iv-skew-flip", "orders_enabled": False}
        runtime = iv_skew_flip_runtime
        snapshot = runtime.stop()
        if iv_skew_flip_runtime is runtime and snapshot.get("status") == "STOPPED":
            iv_skew_flip_runtime = None
        publish_page_update("iv-skew-flip", "PATCH", {
            **_iv_page_runtime_payload(snapshot),
            "page_push_publisher": page_push_publisher_snapshot(),
        })
        return snapshot


def _iv_page_runtime_payload(snapshot: dict | None, *, include_diagnostics: bool = True) -> dict:
    """One read-only browser telemetry contract for both push and recovery.

    Do not replace the runtime's hot-path readiness API or introduce broker I/O.
    """
    sampled = datetime.now(timezone.utc)
    data = {"sampled_at_ms": int(sampled.timestamp() * 1000),
            "market_open": _nse_market_is_open(sampled), "runtime": snapshot}
    return _enrich_iv_page_payload(data) if include_diagnostics else data


def _enrich_iv_page_payload(data: dict) -> dict:
    snapshot = data.get("runtime")
    if not isinstance(snapshot, dict):
        return data
    shared = shared_index_market_data_runner.health_snapshot(lightweight_transport=True)
    journal = shared_index_observation_journal
    if journal is not None:
        shared["observation_journal"] = journal.snapshot()
    transport = (shared.get("lifecycle") or {}).get("shared_websocket") or {}
    spot_feed = snapshot.get("spot_feed") or {}
    shared = {key: shared[key] for key in (
        "enabled", "checked_at", "initial_option_bootstrap_done", "last_error",
        "option_expiry_selection", "event_transport", "consumer_hub",
        "pipeline_observability", "observation_journal",
    ) if key in shared}
    return {**data, "runtime": {**snapshot, "spot_feed": {**spot_feed, "transport": transport}, "market_data_connection": {
                **(snapshot.get("market_data_connection") or {}), "runner": shared,
            }}}


def _iv_page_push_snapshot():
    enabled = _get_iv_scanner_enabled()
    with _iv_skew_flip_runtime_lock:
        runtime = iv_skew_flip_runtime
        snapshot = runtime.snapshot() if runtime is not None else None
    return {
        "saved_enabled": enabled,
        **_iv_page_runtime_payload(snapshot),
        "page_push_publisher": page_push_publisher_snapshot(),
        "orders_enabled": False,
    }


configure_page_push_snapshot("iv-skew-flip", _iv_page_push_snapshot)
configure_payload_enricher("iv-skew-flip", _enrich_iv_page_payload)


@app.get("/api/v1/scanner/iv-skew-flip/baskets")
def iv_skew_flip_basket_registry():
    """Read-only freshness and provenance status for NIFTY/BANKNIFTY baskets."""
    with SessionLocal() as db:
        records = (
            db.query(IVConstituentBasketVersion)
            .filter(IVConstituentBasketVersion.underlying.in_(("NIFTY", "BANKNIFTY")))
            .order_by(
                IVConstituentBasketVersion.effective_date.desc(),
                IVConstituentBasketVersion.created_at.desc(),
                IVConstituentBasketVersion.id.desc(),
            )
            .all()
        )
    return summarize_basket_registry(records, as_of=datetime.now(timezone.utc).date())



@app.get("/api/latest-alert")
def iv_early_entry_latest_alert(
    limit: int = 20,
    before_observed_at_ns: int | None = None,
    before_id: int | None = None,
    underlying: str | None = None,
):
    """Read-only NIFTY Weekly + BANKNIFTY Monthly alert history."""
    symbol = str(underlying or "").strip().upper() or None
    if symbol not in {None, "NIFTY", "BANKNIFTY"}:
        raise HTTPException(status_code=422, detail="underlying must be NIFTY or BANKNIFTY")
    if (before_observed_at_ns is None) != (before_id is None):
        raise HTTPException(
            status_code=422,
            detail="before_observed_at_ns and before_id must be provided together",
        )
    if before_observed_at_ns is not None and (before_observed_at_ns <= 0 or before_id is None or before_id <= 0):
        raise HTTPException(status_code=422, detail="alert history cursor values must be positive")
    page_size = max(1, min(int(limit), 100))
    store = AlertCooldownStore(SessionLocal, cooldown_seconds=600)
    with _iv_skew_flip_runtime_lock:
        runtime = iv_skew_flip_runtime
        live_by_underlying = runtime.snapshot().get("early_entry_alerts_by_underlying", {}) if runtime is not None else {}
        live = live_by_underlying.get(symbol or "NIFTY")
    rows = store.latest(
        limit=page_size + 1,
        before_observed_at_ns=before_observed_at_ns,
        before_id=before_id,
        underlying=symbol,
    )
    has_more = len(rows) > page_size
    alerts = rows[:page_size]
    next_cursor = None
    if has_more and alerts:
        next_cursor = {
            "before_observed_at_ns": str(alerts[-1]["observed_at_ns"]),
            "before_id": alerts[-1]["id"],
        }
    return {
        "status": "ok",
        "strategy_scope": symbol or "NIFTY_WEEKLY+BANKNIFTY_MONTHLY",
        "orders_enabled": False,
        "live": live or {"state": "WATCH", "signals_allowed": False, "reason": "IV_RUNTIME_STOPPED"},
        "live_by_underlying": live_by_underlying,
        "alerts": alerts,
        "has_more": has_more,
        "next_cursor": next_cursor,
    }

@app.get("/api/v1/scanner/common-daily-context")
def scanner_common_daily_context():
    """Read-only advisory context for any scanner; no live feed interaction."""
    from app.scanner.common_daily_context import optional_status_context
    return optional_status_context().get("daily_index_context",{"quality":"DISABLED"})


@app.get("/api/v1/scanner/iv-skew-flip/status")
def iv_skew_flip_status():
    enabled = _get_iv_scanner_enabled()
    with _iv_skew_flip_runtime_lock:
        runtime = None if iv_skew_flip_runtime is None else iv_skew_flip_runtime.snapshot()
    # This endpoint is polled by the IV page; the bounded health snapshot
    # exposes real lifecycle/transport state plus master-derived expiry metadata.
    # Include durable journal/spool diagnostics in the existing read-only status response.
    shared_runner = _shared_index_runner_health_snapshot()
    lifecycle = shared_runner.get("lifecycle") if isinstance(shared_runner, dict) else {}
    websocket = lifecycle.get("shared_websocket") if isinstance(lifecycle, dict) else {}
    websocket = websocket if isinstance(websocket, dict) else {}
    required_groups = set(websocket.get("required_socket_groups") or ())
    connected_groups = set(websocket.get("connected_groups") or ())
    shared_connected = bool(required_groups and required_groups.issubset(connected_groups))
    shared_ready = bool(shared_runner.get("enabled") and shared_runner.get("initial_option_bootstrap_done"))
    if runtime is not None:
        runner_status = str(runtime.get("status") or "UNKNOWN")
        runner_health = runtime.get("health") if isinstance(runtime.get("health"), dict) else {}
    elif shared_runner.get("last_error"):
        runner_status = "SHARED_RUNNER_ERROR"
        runner_health = {"status": runner_status, "reason": str(shared_runner.get("last_error"))[:200],
                         "worker_alive": False, "shared_runner_ready": False, "degraded": True}
    elif not shared_runner.get("enabled"):
        runner_status = "STARTING_SHARED_RUNNER"
        runner_health = {"status": runner_status, "reason": "Waiting for Shared Index Runner startup",
                         "worker_alive": False, "shared_runner_ready": False, "degraded": False}
    elif required_groups and not shared_connected:
        disconnected_groups = set(websocket.get("disconnected_groups") or ())
        runner_status = "SHARED_RUNNER_DISCONNECTED" if disconnected_groups else "SHARED_RUNNER_CONNECTING"
        runner_health = {"status": runner_status, "reason": "Waiting for all required shared WebSocket groups to connect",
                         "worker_alive": False, "shared_runner_ready": False, "degraded": bool(disconnected_groups)}
    elif not shared_ready:
        runner_status = "WAITING_FOR_OPTION_BOOTSTRAP"
        runner_health = {"status": runner_status, "reason": "Waiting for independent valid NIFTY and BANKNIFTY spot observations",
                         "worker_alive": False, "shared_runner_ready": False, "degraded": False}
    else:
        runner_status = "STARTING_IV_RUNTIME"
        runner_health = {"status": runner_status, "reason": "Shared option universe is ready; IV worker startup is pending",
                         "worker_alive": False, "shared_runner_ready": True, "degraded": False}
    if runtime is not None:
        runtime = {**runtime, "spot_feed": {**(runtime.get("spot_feed") or {}), "transport": websocket}}
    sampled = datetime.now(timezone.utc)
    from app.scanner.common_daily_context import optional_status_context, iv_status_evidence
    now_ms=int(sampled.timestamp()*1000)
    context=optional_status_context(now_ms)
    if context:
        context["daily_index_strategy_evidence"]=iv_status_evidence(runtime,now_ms)
    return {**context, "status": "ok", "desired_state": "ON" if enabled else "OFF", "saved_enabled": enabled,
            "sampled_at_ms": int(sampled.timestamp() * 1000), "market_open": _nse_market_is_open(sampled),
            "page_push_publisher": page_push_publisher_snapshot(),
            "runner_status": runner_status, "runner_health": runner_health,
            "shared_runner": shared_runner,
            "shared_runner_connected": shared_connected,
            "shared_runner_ready": shared_ready,
            "runtime": runtime, "orders_enabled": False}


def _iv_runtime_selected_expiry(symbol: str) -> str | None:
    """Return the active IV chain expiry, normalized to the DB ISO date.

    Durable history must follow the live scanner's selected universe; choosing
    the nearest expiry that happens to have saved rows can silently show a
    different weekly/monthly contract.
    """
    stream_id = "NIFTY_WEEKLY" if symbol == "NIFTY" else "BANKNIFTY_MONTHLY"
    with _iv_skew_flip_runtime_lock:
        runtime = None if iv_skew_flip_runtime is None else iv_skew_flip_runtime.snapshot()
    if not runtime or runtime.get("status") != "RUNNING":
        return None
    chain = (runtime.get("option_chains") or {}).get(stream_id) or {}
    raw_expiry = (chain.get("expiry_selection") or {}).get("selected_expiry")
    if not raw_expiry:
        return None
    value = str(raw_expiry).strip()
    for fmt in ("%d%b%Y", "%d%b%y", "%Y-%m-%d", "%d-%b-%Y", "%d-%b-%y"):
        try:
            return datetime.strptime(value.upper(), fmt).date().isoformat()
        except ValueError:
            continue
    app_logger.warning("IV runtime selected an unparseable expiry for {}: {}", symbol, value)
    return None


@app.get("/api/v1/scanner/iv-skew-flip/timeseries")
def iv_skew_flip_option_timeseries(
    underlying: str = "NIFTY",
    expiry: str | None = None,
    window_seconds: int = 600,
    limit: int = 20000,
):
    """Return source-timestamped IV and paired spot observations for live charts."""
    symbol = str(underlying or "").strip().upper()
    if symbol not in {"NIFTY", "BANKNIFTY"}:
        raise HTTPException(status_code=422, detail="underlying must be NIFTY or BANKNIFTY")
    window_seconds = max(60, min(int(window_seconds), 1800))
    limit = max(100, min(int(limit), 30000))
    now_ns = time_module.time_ns()
    cutoff_ns = now_ns - window_seconds * 1_000_000_000
    try:
        with SessionLocal() as db:
            selected_expiry = str(expiry or "").strip()
            if not selected_expiry:
                # Prefer the active runtime's exact weekly/monthly universe.
                # Only use the historical nearest-expiry fallback when the
                # scanner is stopped and therefore has no active selection.
                selected_expiry = _iv_runtime_selected_expiry(symbol) or ""
            if not selected_expiry:
                today_ist = datetime.now(ZoneInfo("Asia/Kolkata")).date()
                expiry_dates = (
                    db.query(IVOptionObservation.expiry)
                    .filter(IVOptionObservation.underlying == symbol)
                    .distinct()
                    .all()
                )
                future_expiries = []
                for (raw_expiry,) in expiry_dates:
                    try:
                        parsed_expiry = date.fromisoformat(str(raw_expiry))
                    except (TypeError, ValueError):
                        continue
                    if parsed_expiry >= today_ist:
                        future_expiries.append((parsed_expiry, str(raw_expiry)))
                selected_expiry = min(future_expiries)[1] if future_expiries else ""
            if not selected_expiry:
                return {"status": "ok", "underlying": symbol, "expiry": None,
                        "window_seconds": window_seconds, "count": 0, "observations": []}
            base_query = db.query(IVOptionObservation).filter(
                IVOptionObservation.underlying == symbol,
                IVOptionObservation.expiry == selected_expiry,
                IVOptionObservation.source_timestamp_ns <= now_ns,
            )
            rows = (
                base_query.filter(IVOptionObservation.source_timestamp_ns >= cutoff_ns)
                .order_by(IVOptionObservation.source_timestamp_ns.desc())
                .limit(limit)
                .all()
            )
            # The option quote timestamp remains separate from the Greeks
            # response-capture timestamp. A recent Angel One Greeks capture may
            # be LIVE for IV while the quote/spot clocks retain their own ages.
            data_status = "LAST"
            # After the live window expires (including overnight and across
            # non-trading days), retain the newest durable observations for this
            # exact expiry. The query remains bounded by limit and never mixes
            # another expiry or manufactures samples.
            if not rows:
                rows = (
                    base_query
                    .order_by(IVOptionObservation.source_timestamp_ns.desc())
                    .limit(limit)
                    .all()
                )
                data_status = "LAST"
    except Exception as exc:
        app_logger.exception("IV option time-series read failed")
        raise HTTPException(
            status_code=503,
            detail={"message": "IV option time-series is temporarily unavailable.",
                    "reason": f"{type(exc).__name__}: {exc}"},
        ) from exc
    rows.reverse()  # keep the newest bounded window in chronological order
    active_runtime = iv_skew_flip_runtime
    stream_id = "NIFTY_WEEKLY" if symbol == "NIFTY" else "BANKNIFTY_MONTHLY"
    active_tokens = active_runtime.active_option_tokens(stream_id, selected_expiry) if active_runtime is not None and callable(getattr(active_runtime, "active_option_tokens", None)) else frozenset()
    fresh_iv_tokens = {
        row.token for row in rows
        if row.token in active_tokens and valid_persisted_native_iv(row, now_ns)
        and 0 <= now_ns - int(row.iv_timestamp_ns) <= 90_000_000_000
    }
    iv_live_contracts = len(fresh_iv_tokens) if _nse_market_is_open(datetime.fromtimestamp(now_ns / 1e9, tz=timezone.utc)) else 0
    from app.market_data.shared_index_option_selection import LOCKED_OPTION_CONTRACT_COUNTS
    iv_expected_contracts = LOCKED_OPTION_CONTRACT_COUNTS[symbol]
    data_status = (
        "LIVE" if iv_live_contracts == iv_expected_contracts and len(active_tokens) == iv_expected_contracts
        else "PARTIAL" if iv_live_contracts > 0
        else "LAST"
    )
    observations = [
        {
            "token": row.token,
            "strike": row.strike,
            "option_type": row.option_type,
            "timestamp_ns": row.source_timestamp_ns,
            "spot_timestamp_ns": row.spot_timestamp_ns if 0 < (row.spot_timestamp_ns or 0) <= now_ns else None,
            "spot_price": row.spot_price if 0 < (row.spot_timestamp_ns or 0) <= now_ns else None,
            "iv": row.iv if valid_iv else None,
            "iv_timestamp_ns": row.iv_timestamp_ns if valid_iv else None,
            "iv_source": "ANGEL_ONE" if valid_iv else None,
        }
        for row in rows
        for valid_iv in (valid_persisted_native_iv(row, now_ns),)
    ]
    return {
        "status": "ok",
        "underlying": symbol,
        "expiry": selected_expiry,
        "window_seconds": window_seconds,
        "count": len(observations),
        "observations": observations,
        "data_status": (data_status if any(item["iv"] is not None for item in observations) else "SPOT_ONLY") if observations else "EMPTY",
        "iv_live_contracts": iv_live_contracts,
        "iv_expected_contracts": iv_expected_contracts,
        "fallback": bool(observations and data_status in {"LAST", "PARTIAL"}),
        "source": "iv_option_observations",
    }


def _capture_iv_broker_option_snapshot(underlying: str = "NIFTY"):
    runtime = iv_skew_flip_runtime
    if runtime is None or runtime.lifecycle_status() != "RUNNING":
        raise RuntimeError("IV Scanner runner must be ON before broker option snapshot capture")
    symbol = str(underlying or "").strip().upper()
    stream_id = {"NIFTY": "NIFTY_WEEKLY", "BANKNIFTY": "BANKNIFTY_MONTHLY"}.get(symbol)
    if stream_id is None:
        raise ValueError("underlying must be NIFTY or BANKNIFTY")
    universe, spot = runtime.broker_snapshot_context(stream_id)
    return capture_angelone_option_snapshot(
        universe=universe,
        spot_snapshot=spot,
        client=MarketDataClient(),
        session_factory=SessionLocal,
    )


def _iv_snapshot_saved_today(day, underlying: str = "NIFTY", expected_contracts: int | None = None):
    # Only the exact current expiry and roster can complete the EOD capture.
    # Distinct retired ATM tokens or missing/invalid Greeks cannot do so.
    from app.market_data.shared_index_option_selection import LOCKED_OPTION_CONTRACT_COUNTS
    start = int(datetime.combine(day, time(15, 27), tzinfo=IST).timestamp() * 1_000_000_000)
    end = min(time_module.time_ns(), int(datetime.combine(day, time.max, tzinfo=IST).timestamp() * 1_000_000_000))
    symbol = str(underlying or "").strip().upper()
    stream_id = {"NIFTY": "NIFTY_WEEKLY", "BANKNIFTY": "BANKNIFTY_MONTHLY"}.get(symbol)
    runtime = iv_skew_flip_runtime
    if stream_id is None or runtime is None:
        return False
    try:
        universe, _ = runtime.broker_snapshot_context(stream_id)
    except RuntimeError:
        return False
    expiry = universe.expiry
    tokens = runtime.active_option_tokens(stream_id, expiry)
    expected = LOCKED_OPTION_CONTRACT_COUNTS[symbol]
    if len(tokens) != expected or (expected_contracts is not None and expected_contracts != expected):
        return False
    with SessionLocal() as db:
        received_iv_contracts = db.query(
            func.count(func.distinct(IVOptionObservation.token))
        ).filter(
            IVOptionObservation.underlying == symbol,
            IVOptionObservation.expiry == expiry,
            IVOptionObservation.token.in_(tokens),
            IVOptionObservation.iv_source == "ANGEL_ONE",
            IVOptionObservation.iv > 0,
            IVOptionObservation.iv <= 500,
            IVOptionObservation.iv_timestamp_ns >= start,
            IVOptionObservation.iv_timestamp_ns <= end,
            IVOptionObservation.iv_timestamp_ns <= IVOptionObservation.sampled_at_ns,
            IVOptionObservation.sampled_at_ns >= start,
            IVOptionObservation.sampled_at_ns <= end,
        ).scalar() or 0
        return received_iv_contracts == expected


@app.post("/api/v1/scanner/iv-skew-flip/snapshot")
def capture_iv_skew_flip_broker_snapshot(underlying: str = "NIFTY"):
    """Manually fetch Angel One Greeks + FULL quote for the selected active IV chain."""
    try:
        return _capture_iv_broker_option_snapshot(underlying)
    except Exception as exc:
        app_logger.exception("Manual IV broker option snapshot failed")
        raise HTTPException(
            status_code=503,
            detail={"message": "Angel One option-chain snapshot could not be captured.", "reason": str(exc)},
        ) from exc


@app.get("/api/v1/scanner/iv-skew-flip/history")
def iv_skew_flip_option_history(underlying: str = "NIFTY", expiry: str | None = None, limit: int = 1000):
    """Return the newest durable option observation per contract for display as LAST."""
    symbol = str(underlying or "").strip().upper()
    if symbol not in {"NIFTY", "BANKNIFTY"}:
        raise HTTPException(status_code=422, detail="underlying must be NIFTY or BANKNIFTY")
    limit = max(1, min(int(limit), 2000))
    now_ns = time_module.time_ns()
    try:
        with SessionLocal() as db:
            selected_expiry = str(expiry or "").strip()
            if not selected_expiry:
                # Prefer the active runtime's exact weekly/monthly universe.
                # Only use the historical nearest-expiry fallback when the
                # scanner is stopped and therefore has no active selection.
                selected_expiry = _iv_runtime_selected_expiry(symbol) or ""
            if not selected_expiry:
                today_ist = datetime.now(ZoneInfo("Asia/Kolkata")).date()
                expiry_dates = (
                    db.query(IVOptionObservation.expiry)
                    .filter(IVOptionObservation.underlying == symbol)
                    .distinct()
                    .all()
                )
                future_expiries = []
                for (raw_expiry,) in expiry_dates:
                    try:
                        parsed_expiry = date.fromisoformat(str(raw_expiry))
                    except (TypeError, ValueError):
                        continue
                    if parsed_expiry >= today_ist:
                        future_expiries.append((parsed_expiry, str(raw_expiry)))
                selected_expiry = min(future_expiries)[1] if future_expiries else ""
            if not selected_expiry:
                return {"status": "ok", "underlying": symbol, "expiry": None, "count": 0, "metrics": []}
            latest_per_token = (
                db.query(
                    IVOptionObservation.token.label("token"),
                    func.max(IVOptionObservation.source_timestamp_ns).label("latest_tick"),
                )
                .filter(
                    IVOptionObservation.underlying == symbol,
                    IVOptionObservation.expiry == selected_expiry,
                    IVOptionObservation.source_timestamp_ns <= now_ns,
                )
                .group_by(IVOptionObservation.token)
                .subquery()
            )
            rows = (
                db.query(IVOptionObservation)
                .join(
                    latest_per_token,
                    (IVOptionObservation.token == latest_per_token.c.token)
                    & (IVOptionObservation.source_timestamp_ns == latest_per_token.c.latest_tick),
                )
                .filter(
                    IVOptionObservation.underlying == symbol,
                    IVOptionObservation.expiry == selected_expiry,
                    IVOptionObservation.source_timestamp_ns <= now_ns,
                )
                .order_by(IVOptionObservation.strike.asc(), IVOptionObservation.option_type.asc())
                .limit(limit)
                .all()
            )
            # A later quote-only/partial Greeks response must not erase the
            # last valid broker IV shown for that contract.
            # Multiple 1-second option ticks can reuse one 30-second Greeks
            # response. Deduplicate by the Greeks capture timestamp before
            # selecting the latest and prior snapshots for broker-IV deltas.
            iv_capture_time = IVOptionObservation.iv_timestamp_ns
            distinct_iv_captures = (
                db.query(
                    IVOptionObservation.token.label("token"),
                    IVOptionObservation.strike.label("strike"),
                    IVOptionObservation.option_type.label("option_type"),
                    iv_capture_time.label("capture_ns"),
                    func.max(IVOptionObservation.id).label("observation_id"),
                )
                .filter(
                    IVOptionObservation.underlying == symbol,
                    IVOptionObservation.expiry == selected_expiry,
                    IVOptionObservation.iv_source == "ANGEL_ONE",
                    IVOptionObservation.iv > 0,
                    IVOptionObservation.iv <= 500,
                    IVOptionObservation.iv_timestamp_ns > 0,
                    IVOptionObservation.iv_timestamp_ns <= now_ns,
                    IVOptionObservation.iv_timestamp_ns <= IVOptionObservation.sampled_at_ns,
                    IVOptionObservation.source_timestamp_ns <= now_ns,
                )
                .group_by(
                    IVOptionObservation.token, IVOptionObservation.strike,
                    IVOptionObservation.option_type, iv_capture_time,
                )
                .subquery()
            )
            ranked_iv_captures = (
                db.query(
                    distinct_iv_captures.c.token.label("token"),
                    distinct_iv_captures.c.observation_id.label("observation_id"),
                    func.row_number().over(
                        partition_by=(
                            distinct_iv_captures.c.token, distinct_iv_captures.c.strike,
                            distinct_iv_captures.c.option_type,
                        ),
                        order_by=distinct_iv_captures.c.capture_ns.desc(),
                    ).label("row_number"),
                )
                .subquery()
            )
            latest_iv_rows = (
                db.query(IVOptionObservation)
                .join(ranked_iv_captures, IVOptionObservation.id == ranked_iv_captures.c.observation_id)
                .filter(ranked_iv_captures.c.row_number == 1)
                .all()
            )
            prior_iv_rows = (
                db.query(IVOptionObservation)
                .join(ranked_iv_captures, IVOptionObservation.id == ranked_iv_captures.c.observation_id)
                .filter(ranked_iv_captures.c.row_number == 2)
                .all()
            )
            last_valid_iv_by_identity = {
                (row.token, row.strike, row.option_type): row for row in latest_iv_rows
            }
            prior_iv_by_identity = {
                (row.token, row.strike, row.option_type): row for row in prior_iv_rows
            }
    except Exception as exc:
        app_logger.exception("IV option history read failed")
        raise HTTPException(
            status_code=503,
            detail={"message": "Durable IV option history is temporarily unavailable.", "reason": f"{type(exc).__name__}: {exc}"},
        ) from exc
    metrics = []
    for row in rows:
        # Underlying and expiry were pinned by SQL; strike and side belong
        # to the display row's identity, not just to a reused token.
        identity = (row.token, row.strike, row.option_type)
        iv_row = last_valid_iv_by_identity.get(identity)
        prior_iv_row = prior_iv_by_identity.get(identity)
        metrics.append({
            "token": row.token,
            "underlying": row.underlying,
            "expiry": row.expiry,
            "strike": row.strike,
            "option_type": row.option_type,
            "oi": row.oi,
            "volume": row.volume,
            "oi_live": False,
            "oi_timestamp_ns": row.oi_timestamp_ns if row.oi is not None else None,
            "oi_stale": row.oi is not None,
            "iv": iv_row.iv if iv_row is not None else None,
            "iv_source": "ANGEL_ONE" if iv_row is not None else None,
            "iv_unit": "PERCENT",
            "iv_change_since_prev": (
                round(iv_row.iv - prior_iv_row.iv, 4)
                if iv_row is not None and prior_iv_row is not None
                and iv_row.iv is not None and prior_iv_row.iv is not None else None
            ),
            "iv_interval_seconds": (
                round((iv_row.iv_timestamp_ns - prior_iv_row.iv_timestamp_ns) / 1_000_000_000, 2)
                if iv_row is not None and prior_iv_row is not None else None
            ),
            "iv_live": False,
            "iv_status": "LAST" if iv_row is not None else "UNAVAILABLE",
            "iv_source_timestamp_ns": iv_row.source_timestamp_ns if iv_row is not None else None,
            "iv_timestamp_ns": iv_row.iv_timestamp_ns if iv_row is not None else None,
            "iv_input": "BROKER_NATIVE" if iv_row is not None else None,
            "mark": row.mark,
            "ltp": row.ltp,
            "source_timestamp_ns": row.source_timestamp_ns,
            "spot_timestamp_ns": row.spot_timestamp_ns,
            "spot_price": row.spot_price,
            "sampled_at_ns": row.sampled_at_ns,
            "volume_change_1s": None,
            "volume_change_pct_1s": None,
            "oi_change_1s": None,
            "oi_change_pct_1s": None,
            "iv_change_1s": None,
            "ltp_change_1s": None,
            "ltp_change_pct_1s": None,
        })
    return {
        "status": "ok",
        "underlying": symbol,
        "expiry": selected_expiry,
        "expiry_type": "WEEKLY" if symbol == "NIFTY" else "MONTHLY",
        "count": len(metrics),
        "metrics": metrics,
        "data_status": "LAST" if metrics else "EMPTY",
        "snapshot_at_ns": max((row.sampled_at_ns for row in rows), default=None),
        "source": "ANGEL_ONE",

    }


@app.post("/api/v1/scanner/iv-skew-flip/config")
def save_iv_skew_flip_config(payload: dict):
    """Manual runner controls are retired; IV starts and recovers automatically."""
    raise HTTPException(
        status_code=410,
        detail="Manual IV Scanner ON/OFF controls are retired; the scanner runs in automatic mode.",
    )


@app.post("/api/v1/scanner/iv-skew-flip/start")
def start_iv_skew_flip_scanner():
    raise HTTPException(
        status_code=410,
        detail="Manual IV Scanner start is retired; automatic startup owns the lifecycle.",
    )


@app.post("/api/v1/scanner/iv-skew-flip/stop")
def stop_iv_skew_flip_scanner():
    raise HTTPException(
        status_code=410,
        detail="Manual IV Scanner stop is retired; the scanner runs in automatic mode.",
    )


@app.get("/api/v1/scanner/iv-skew-flip/validation")
def iv_skew_flip_validation(underlying: str = "NIFTY", expiry_type: str | None = None):
    """Read-only descriptive forward outcomes from the dedicated spot-tick history."""
    symbol = str(underlying or "").strip().upper()
    if symbol not in {"NIFTY", "BANKNIFTY"}:
        raise HTTPException(status_code=422, detail="underlying must be NIFTY or BANKNIFTY")
    expiry = str(expiry_type).strip().upper() if expiry_type else None
    if expiry is not None and expiry not in {"WEEKLY", "MONTHLY"}:
        raise HTTPException(status_code=422, detail="expiry_type must be WEEKLY or MONTHLY")
    db = SessionLocal()
    try:
        rows = load_persisted_forward_outcomes(
            db, underlying=symbol, expiry_type=expiry,
            horizons_minutes=(10, 30, 60),
        )
        event_query = db.query(IVSignalEvent).filter(
            IVSignalEvent.underlying == symbol,
            IVSignalEvent.state.in_(("PRE_MOVE", "CONFIRMED")),
            IVSignalEvent.direction.in_(("BULLISH", "BEARISH")),
        )
        if expiry:
            event_query = event_query.filter(IVSignalEvent.expiry_type == expiry)
        stored_events = event_query.order_by(IVSignalEvent.event_timestamp_ns.asc()).all()
        eligible_events = [
            SignalEvent(
                event_timestamp_ns=item.event_timestamp_ns,
                spot_price=item.spot_price,
                direction=item.direction,
                state=item.state,
                underlying=item.underlying,
                spot_timestamp_ns=item.spot_timestamp_ns,
            )
            for item in stored_events
        ]
        return {
            "status": "ok",
            "underlying": symbol,
            "expiry_type": expiry,
            "source": "iv_spot_observations",
            "eligible_events": len(eligible_events),
            "events_with_measured_outcomes": len({
                (event.event_timestamp_ns, event.direction, event.state, event.underlying)
                for event, _ in rows
            }),
            "summary": summarize_forward_outcomes(eligible_events, rows),
            "date_wise": summarize_walk_forward_by_date(rows, eligible_events),
            "orders_enabled": False,
            "interpretation": "descriptive forward returns only; not accuracy, profitability, or out-of-sample validation",
        }
    finally:
        db.close()


def _database_health_failure_class(exc: Exception) -> str:
    """Classify readiness failures without exposing database driver details."""
    if isinstance(exc, DatabaseHealthProbeTimeout) or isinstance(exc, asyncio.TimeoutError):
        return "DATABASE_PROBE_TIMEOUT"
    if isinstance(exc, DatabaseHealthProbeBusy):
        return "DATABASE_PROBE_BUSY"
    dialect_name = getattr(getattr(engine, "dialect", None), "name", None)
    message = str(exc).lower()
    if dialect_name == "sqlite" and any(
        marker in message
        for marker in ("database is locked", "database table is locked", "database is busy")
    ):
        return "SQLITE_CONTENTION"
    return "DATABASE_CHECK_FAILURE"


@app.get("/api/v1/runtime/admission")
async def runtime_admission_health():
    return {
        "admission": runtime_admission.snapshot(),
        "read_executors": {"dashboard": _dashboard_read_executor.snapshot(),
                           "readiness": _health_read_executor.snapshot(),
                           "runtime_diagnostics_http": runtime_diagnostics_responses.snapshot(),
                           "feed_health_http": feed_health_responses.snapshot(),
                           "dashboard_http": dashboard_responses.snapshot(),
                           "page": page_read_executor_snapshot()},
        "live_orders": "OFF",
    }


@app.get("/health/live")
async def health_liveness_check():
    """Fast process liveness probe; deliberately performs no DB or broker I/O."""
    return {"status": "ok", "app": settings.app_name, "version": "0.1.0"}


@app.get("/health")
async def health_check():
    # The database probe is synchronously bounded, not asynchronous. Running
    # it on the ASGI loop delays unrelated liveness/WebSocket traffic. Use
    # A dedicated, cancellation-fenced read bulkhead for readiness.
    try:
        return await _health_read_executor.run(_health_check_sync, timeout=4.0)
    except (ReadExecutorBusy, ReadExecutorTimeout):
        return JSONResponse(status_code=503, content={
            "status": "degraded", "app": settings.app_name, "version": "0.1.0",
            "database": "Readiness capacity unavailable",
        })


def _health_check_sync():
    # Fail immediately when a finite pool is already saturated. A healthy
    # response still requires a real SELECT 1 below.
    pool_snapshot = database_pool_snapshot()
    if pool_snapshot.get("saturated") is True:
        runtime_diagnostics.record(
            component="Database",
            error_type="PoolSaturated",
            message="Database connection pool is at its configured checkout capacity",
            endpoint="/health",
            context={"event": "health_check", "database_pool": pool_snapshot},
        )
        return JSONResponse(
            status_code=503,
            content={
                "status": "degraded",
                "app": settings.app_name,
                "version": "0.1.0",
                "database": "Pool saturated",
                "database_pool": pool_snapshot,
            },
        )


    try:
        # Use the daemon-thread, single-flight helper: a timed-out DB checkout
        # must not hold the ASGI default executor open during request shutdown.
        check_database_bounded(probe=check_database, timeout_seconds=0.75)
    except Exception as exc:
        failure_class = (
            "DATABASE_PROBE_TIMEOUT"
            if isinstance(exc, asyncio.TimeoutError)
            else _database_health_failure_class(exc)
        )
        exception_type = (
            "DatabaseProbeTimeout"
            if failure_class == "DATABASE_PROBE_TIMEOUT"
            else type(exc).__name__
        )
        failure_pool_snapshot = database_pool_snapshot()
        runtime_diagnostics.record(
            component="Database",
            error_type=exception_type if failure_class == "DATABASE_PROBE_TIMEOUT" else failure_class,
            message=f"Database readiness probe failed ({exception_type})",
            endpoint="/health",
            context={
                "event": "health_check",
                "database_failure_class": failure_class,
                "database_exception_type": exception_type,
                "database_pool": failure_pool_snapshot,
            },
        )
        app_logger.error(
            "Health check database failure ({}; exception={})",
            failure_class,
            exception_type,
        )
        database_status = (
            "Contended"
            if failure_class == "SQLITE_CONTENTION"
            else "Probe busy"
            if failure_class == "DATABASE_PROBE_BUSY"
            else "Probe timed out"
            if failure_class == "DATABASE_PROBE_TIMEOUT"
            else "Disconnected"
        )
        return JSONResponse(
            status_code=503,
            content={
                "status": "degraded",
                "app": settings.app_name,
                "version": "0.1.0",
                "database": database_status,
                "database_error_class": failure_class,
                "database_pool": failure_pool_snapshot,
            },
        )

    return {
        "status": "ok",
        "app": settings.app_name,
        "version": "0.1.0",
        "database": "Connected",
        "database_pool": database_pool_snapshot(),
    }

