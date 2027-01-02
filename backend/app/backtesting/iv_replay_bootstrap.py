"""Date-free evaluator startup acceptance, only inside a fresh offline worker.

The smoke initializes the real replay store/engine, then rejects empty input.
Python guards supplement (never replace) the systemd kernel isolation.
"""
from contextlib import contextmanager
from importlib.abc import MetaPathFinder
from math import isfinite
import os
import sys
import threading
from time import perf_counter
from unittest.mock import patch

CONTRACT = "iv-offline-evaluator-bootstrap-v1"
MEMORY_URL = "sqlite:///:memory:"
OFFLINE_FALSE_FLAGS = (
    "TELEGRAM_ENABLED", "WHATSAPP_ENABLED", "EMAIL_ENABLED",
    "BACKTESTING_ENABLED", "BACKTEST_CONTRACT_MASTER_AUTO_SYNC",
    "LIVE_MARKET_DATA_PERSISTENCE_ENABLED", "SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED",
    "SHARED_INDEX_LIVE_ONLY_ISOLATION_PROFILE", "SHARED_INDEX_RECORDER_PROCESS_ENABLED",
    "SHOONYA_MARKET_DATA_ENABLED", "VMI_ENABLED", "VMI_AUTO_ENABLED", "VMI_MANUAL_ENABLED",
    "VMI_AI_SCANNER_INFLUENCE_ENABLED", "VMI_AUTO_TRADING_ENABLED",
)
EMPTY_CREDENTIALS = (
    "angel_api_key", "angel_client_id", "angel_password", "angel_totp_secret",
    "SHOONYA_UID", "SHOONYA_ACTID", "SHOONYA_ACCESS_TOKEN",
    "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "WHATSAPP_ACCESS_TOKEN",
    "EMAIL_SMTP_PASSWORD", "GEMINI_API_KEY", "VMI_ALT_VISION_API_KEY",
)
LIVE_MODULES = (
    "app.main", "app.market_data.shared_index_market_data_runner",
    "app.market_data.common_websocket", "app.market_data.shared_index_feed_process",
    "app.scanner.iv_skew_flip.runtime",
)
ZERO_COUNTS = (
    "file_sqlite_connections", "socket_attempts", "process_spawn_attempts",
    "background_thread_starts", "live_module_import_attempts",
    "evaluator_frames", "signals_generated", "telegram_sent", "live_orders",
)


def validate_offline_environment(environ):
    if environ.get("DATABASE_URL") != MEMORY_URL or any(
        environ.get(name) != "false" for name in OFFLINE_FALSE_FLAGS
    ):
        raise ValueError("explicit private replay database and disabled integration flags required")


def _is_live_module(name):
    return any(name == prefix or name.startswith(prefix + ".") for prefix in LIVE_MODULES)


@contextmanager
def bootstrap_fence():
    """Fail on attempted side effects, even if a dependency catches the exception."""
    counts = {name: 0 for name in ZERO_COUNTS}
    counts["memory_sqlite_connections"] = 0
    active = True

    def deny(counter):
        counts[counter] += 1
        raise RuntimeError("offline bootstrap forbidden operation: " + counter)

    def audit(event, args):
        if not active:
            return
        if event == "sqlite3.connect":
            if args[0] != ":memory:":
                deny("file_sqlite_connections")
            counts["memory_sqlite_connections"] += 1
        elif event.startswith("socket."):
            deny("socket_attempts")
        elif event in {"subprocess.Popen", "os.system", "os.exec", "os.posix_spawn", "os.fork", "os.forkpty"}:
            deny("process_spawn_attempts")

    class LiveStartupFinder(MetaPathFinder):
        def find_spec(self, fullname, path=None, target=None):
            if _is_live_module(fullname):
                deny("live_module_import_attempts")
            return None

    finder = LiveStartupFinder()
    # Hooks cannot be removed; a dormant hook becomes inert on exit. Real smoke
    # is a single invocation in a fresh short-lived worker.
    sys.addaudithook(audit)
    sys.meta_path.insert(0, finder)
    try:
        # Prove the audit hook was actually installed (existing hooks can reject
        # installation). No real networking/DB side effect in this self-test.
        try:
            sys.audit("socket.__new__", None)
        except RuntimeError:
            if counts["socket_attempts"] != 1:
                raise ValueError("offline bootstrap audit hook not active")
            counts["socket_attempts"] = 0
        else:
            raise ValueError("offline bootstrap audit hook not active")
        with patch.object(threading.Thread, "start", lambda *a, **k: deny("background_thread_starts")):
            yield counts
    finally:
        active = False
        sys.meta_path.remove(finder)


def probe_evaluator_bootstrap():
    """Run real initialization, deliberately with no date or evaluable frame."""
    validate_offline_environment(os.environ)
    if any(_is_live_module(name) for name in sys.modules) or any(
        name in sys.modules for name in ("app.core.config", "app.core.database", "app.scanner.iv_skew_flip.alerts")
    ):
        raise ValueError("offline evaluator bootstrap requires a fresh worker")
    if os.path.lexists(".env"):
        raise ValueError("offline bootstrap forbids local dotenv loading")
    start = perf_counter()
    with bootstrap_fence() as counts:
        from app.core.config import settings
        if settings.DATABASE_URL != MEMORY_URL or any(
            getattr(settings, name) is not False for name in OFFLINE_FALSE_FLAGS
        ) or any(getattr(settings, name) for name in EMPTY_CREDENTIALS):
            raise ValueError("offline evaluator configuration not private")
        from app.core.database import engine
        if engine.url.get_backend_name() != "sqlite" or engine.url.database != ":memory:":
            raise ValueError("offline evaluator global engine not private")
        from app.scanner.iv_skew_flip.alerts import replay

        def refuse_frame(*args, **kwargs):
            counts["evaluator_frames"] += 1
            raise RuntimeError("date-free bootstrap must never evaluate a frame")

        with patch.object(replay.IVEarlyEntryAlertEngine, "evaluate", refuse_frame):
            try:
                replay.replay_frames((), max_frames=1, research_candidates=True)
            except ValueError as exc:
                if str(exc) != "empty replay":
                    raise
            else:
                raise ValueError("offline evaluator did not reject empty input")
        if any(_is_live_module(name) for name in sys.modules):
            raise ValueError("live startup module imported")
    report = {
        "contract": CONTRACT,
        "status": "EMPTY_INPUT_INITIALIZED_AND_REJECTED",
        **counts,
        "bootstrap_seconds": perf_counter() - start,
        "private_database_verified": True,
        "offline_settings_verified": True,
        "historical_data_used": False,
        "live_startup_modules_imported": False,
    }
    validate_bootstrap(report)
    return report


def validate_bootstrap(report):
    if (not isinstance(report, dict) or report.get("contract") != CONTRACT
            or report.get("status") != "EMPTY_INPUT_INITIALIZED_AND_REJECTED"
            or any(type(report.get(name)) is not int or report[name] != 0 for name in ZERO_COUNTS)
            or type(report.get("memory_sqlite_connections")) is not int
            or report["memory_sqlite_connections"] < 1
            or any(report.get(name) is not True for name in ("private_database_verified", "offline_settings_verified"))
            or any(report.get(name) is not False for name in ("historical_data_used", "live_startup_modules_imported"))
            or type(report.get("bootstrap_seconds")) not in (int, float)
            or not isfinite(report["bootstrap_seconds"]) or report["bootstrap_seconds"] <= 0):
        raise ValueError("offline evaluator bootstrap missing or inconsistent")
