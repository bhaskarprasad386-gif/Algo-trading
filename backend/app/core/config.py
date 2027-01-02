from pydantic import ConfigDict, model_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    app_name: str = "Algo Trading Platform"
    APP_UPDATE_VERSION_CODE: int = 1
    APP_UPDATE_VERSION_NAME: str = "1.0"
    APP_UPDATE_NOTES: str = "Initial release"
    APP_UPDATE_APK_URL: str = "https://github.com/bhaskarprasad386-gif/Algo-trading/releases/latest/download/algo-trading-release.apk"
    APP_UPDATE_SHA256: str = ""
    APP_UPDATE_MANDATORY: bool = False
    environment: str = "development"
    debug: bool = False
    SECRET_KEY: str = ""
    DATABASE_URL: str = "sqlite:///./algo_trading.db"

    # Process-local browser/API bulkheads. No broker socket or tick admission
    # is affected; readiness and liveness have separately reserved slots.
    API_HTTP_MAX_INFLIGHT: int = 24
    API_READINESS_MAX_INFLIGHT: int = 4
    API_LIVENESS_MAX_INFLIGHT: int = 8
    API_DASHBOARD_WS_MAX_CLIENTS: int = 16
    API_PAGE_WS_MAX_CLIENTS: int = 24
    API_OTHER_WS_MAX_CLIENTS: int = 24

    # Trading safety limits
    MAX_ORDERS_PER_DAY: int = 20
    MAX_QUANTITY_PER_ORDER: int = 1000
    MAX_POSITION_QUANTITY: int = 5000
    MAX_LOSS: float = 10000.0

    # Shoonya market-data adapter is opt-in and remains shadow/paper only.
    # Credentials are supplied only through the deployment secret store.
    SHOONYA_MARKET_DATA_ENABLED: bool = False
    SHOONYA_UID: str = ""
    SHOONYA_ACTID: str = ""
    SHOONYA_ACCESS_TOKEN: str = ""
    # OAuth credentials for owner-authenticated Shoonya login; secrets supplied via deployment environment.
    SHOONYA_OAUTH_CLIENT_ID: str = ""
    SHOONYA_OAUTH_SECRET_CODE: str = ""
    SHOONYA_MARKET_DATA_MAX_TOKENS: int = 500
    SHOONYA_MARKET_DATA_DISPATCH_QUEUE_MAX: int = 10000
    SHOONYA_MARKET_DATA_RECONNECT_MIN_SECONDS: float = 1.0
    SHOONYA_MARKET_DATA_RECONNECT_MAX_SECONDS: float = 30.0
    SHOONYA_MARKET_DATA_FRAME_TIMEOUT_SECONDS: float = 30.0
    SHOONYA_MARKET_DATA_AUTH_TIMEOUT_SECONDS: float = 15.0

    # Read-only dual-broker quote parity diagnostics; disabled until explicitly enabled.
    PROVIDER_QUOTE_PARITY_ENABLED: bool = False
    PROVIDER_QUOTE_PARITY_DB: str = "./provider_quote_parity.db"
    PROVIDER_QUOTE_PARITY_RETENTION_DAYS: int = 7
    PROVIDER_QUOTE_PARITY_QUEUE_CAPACITY: int = 2048

    # Angel One credentials
    angel_api_key: str = ""
    angel_client_id: str = ""
    angel_password: str = ""
    angel_totp_secret: str = ""
    # Refresh Angel authentication before a long-running WebSocket can reuse an expired session.
    ANGEL_SESSION_REFRESH_INTERVAL_SECONDS: float = 21600.0
    # Bounded Angel One authentication circuit breaker and closed-market pacing.
    ANGEL_AUTH_CIRCUIT_BASE_COOLDOWN_SECONDS: float = 30.0
    ANGEL_AUTH_CIRCUIT_MAX_COOLDOWN_SECONDS: float = 900.0
    ANGEL_AUTH_CLOSED_MARKET_BASE_COOLDOWN_SECONDS: float = 300.0
    ANGEL_AUTH_CLOSED_MARKET_MAX_COOLDOWN_SECONDS: float = 1800.0
    ANGEL_CLOSED_MARKET_RECOVERY_INTERVAL_SECONDS: float = 300.0

    # Live Model IV is an independent, read-only signal lane. Request it by
    # default, but no IPC is opened until a dedicated non-root service UID is
    # explicitly configured after target-host isolation certification.
    # Absolute private directory, provisioned before enabling; empty disables capture.
    IV_NATIVE_HISTORY_DIR: str = ""
    # Compact scanner state only; not a historical archive or backup.
    # Empty disables persistence and retains observation-only process memory.
    IV_OI_MEMORY_PATH: str = "/var/lib/algo-iv-oi-memory/session-state.json"
    IV_MODEL_IV_ENABLED: bool = True
    IV_MODEL_IV_SERVER_UID: int | None = None
    IV_MODEL_IV_SOCKET_PATH: str = "/run/algo-analytics/ingress.sock"

    # Legacy generic live-recorder persistence remains opt-in; Shared Runner tick journaling has its own setting.
    LIVE_MARKET_DATA_PERSISTENCE_ENABLED: bool = False
    # Durable, strategy-neutral journal for every accepted Shared Index Runner tick.
    # Production systemd sets an OS-level exclusive feed ownership lease.
    SHARED_INDEX_OWNER_LOCK: str = ""
    # Optional shadow mailbox for qualification of the external read-only
    # interface. Disabled by default; never changes broker ownership.
    SHARED_INDEX_EXPORT_SNAPSHOT_PATH: str = ""
    # Explicit systemd production profile. Never implicitly enable replay,
    # migrate the spool format, or bypass the sole durable admission boundary.
    SHARED_INDEX_LIVE_ONLY_ISOLATION_PROFILE: bool = False
    # Opt-in isolated child owns the sole spool/SQLite writer. Embedded live-only
    # mode requires the existing feed lease and continuation admission; no replay.
    SHARED_INDEX_RECORDER_PROCESS_ENABLED: bool = False
    # Qualification-only nonblocking durable receipts; requires isolated recorder.
    SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED: bool = False
    # Qualification-only ordered per-key batches; requires both modes above.
    SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED: bool = False
    # Embedded journal receipt-path qualification, separate from the isolated
    # process rollout. Leave disabled until repeated 500ms/no-loss gates pass.
    SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED: bool = False
    # New on-disk format: qualification only; cannot implicitly migrate.
    SHARED_INDEX_SEGMENTED_SPOOL_ENABLED: bool = False
    SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED: bool = True
    SHARED_INDEX_OBSERVATION_JOURNAL_DB: str = "./shared_index_observations.sqlite3"
    SHARED_INDEX_OBSERVATION_QUEUE_MAX: int = 10000
    SHARED_INDEX_OBSERVATION_BATCH_SIZE: int = 250
    SHARED_INDEX_OBSERVATION_FLUSH_SECONDS: float = 0.25
    SHARED_INDEX_OBSERVATION_PUT_TIMEOUT_SECONDS: float = 2.0

    # Historical download/replay/backtesting subsystem is currently unavailable by default.
    BACKTESTING_ENABLED: bool = False
    LIVE_MARKET_DATA_RETENTION_DAYS: int = 1
    # Shared latest-snapshot cache; bounded in-process now, Redis-ready interface later.
    MARKET_DATA_CACHE_MAX_ENTRIES: int = 2000
    MARKET_DATA_CACHE_TTL_SECONDS: float = 15.0
    MARKET_DATA_INGEST_QUEUE_MAX: int = 5000
    MARKET_DATA_INGEST_BATCH_SIZE: int = 100
    MARKET_DATA_INGEST_FLUSH_SECONDS: float = 5.0
    MARKET_DATA_INGEST_PUT_TIMEOUT_SECONDS: float = 2.0

    # WhatsApp Cloud API alerts; disabled until deployment credentials are supplied.
    WHATSAPP_ENABLED: bool = False
    WHATSAPP_ACCESS_TOKEN: str = ""
    WHATSAPP_PHONE_NUMBER_ID: str = ""
    WHATSAPP_GRAPH_API_VERSION: str = "v23.0"
    # Telegram is permanently enabled for IV alerts; credentials determine delivery readiness.
    # Retained for compatibility with other integrations; IV runtime does not use this as a toggle.
    TELEGRAM_ENABLED: bool = True
    TELEGRAM_BOT_TOKEN: str = ""
    TELEGRAM_CHAT_ID: str = ""
    # Existing Telegram control-bot deployments use this allowlisted admin chat list.
    TELEGRAM_ADMIN_CHAT_IDS: str = ""
    # SMTP email alerts; disabled until deployment SMTP credentials are supplied.
    EMAIL_ENABLED: bool = False
    EMAIL_SMTP_HOST: str = ""
    EMAIL_SMTP_PORT: int = 587
    EMAIL_SMTP_USERNAME: str = ""
    EMAIL_SMTP_PASSWORD: str = ""
    EMAIL_FROM_ADDRESS: str = ""
    EMAIL_SMTP_STARTTLS: bool = True
    EMAIL_SMTP_SSL: bool = False
    EMAIL_SMTP_TIMEOUT_SECONDS: float = 10.0

    # Durable historical-download progress database
    BACKTEST_STATUS_DB: str = "./backtest_download_status.sqlite3"

    # Durable historical market-data database (separate from API/job status)
    BACKTEST_DATA_DB: str = "./backtest_market_data.sqlite3"

    # Provider-neutral archive root for completed daily market-data shards.
    # Empty means archiving is opt-in; no automatic archive is attempted.
    MARKET_DATA_ARCHIVE_ROOT: str = ""

    # Durable historical contract-master snapshots
    BACKTEST_CONTRACT_DB: str = "./backtest_contract_master.sqlite3"
    BACKTEST_CONTRACT_MASTER_AUTO_SYNC: bool = False
    BACKTEST_CONTRACT_MASTER_SYNC_INTERVAL_SECONDS: int = 86400

    # Durable historical strategy-run ledger
    BACKTEST_LEDGER_DB: str = "./backtest_strategy_ledger.sqlite3"

    # Durable Universal backtest result ledger (separate from legacy/Cash-Future ledgers)
    BACKTEST_RESULT_LEDGER_DB: str = "./backtest_result_ledger.sqlite3"

    # Visual Market Intelligence (VMI) — additive, isolated, shadow-mode by default
    VMI_ENABLED: bool = True
    VMI_AUTO_ENABLED: bool = True
    VMI_AUTO_SHADOW_MODE: bool = True
    VMI_MANUAL_ENABLED: bool = True
    VMI_AI_SCANNER_INFLUENCE_ENABLED: bool = False
    VMI_AUTO_TRADING_ENABLED: bool = False
    VMI_DB_PATH: str = "./vmi_intelligence.sqlite3"
    VMI_UPLOAD_DIR: str = "./var/vmi_uploads"
    VMI_CHART_CACHE_DIR: str = "./var/vmi_charts"
    VMI_SNAPSHOT_DIR: str = "./var/vmi_snapshots"
    VMI_LEASE_DIR: str = "./var/vmi_leases"
    VMI_SERVICE_HOST: str = "127.0.0.1"
    VMI_SERVICE_PORT: int = 8011
    VMI_INTERNAL_TOKEN: str = ""
    VMI_DISABLE_FLAG_PATH: str = "/etc/algo-vmi/disabled"
    VMI_MAX_UPLOAD_BYTES: int = 5 * 1024 * 1024
    VMI_MAX_UPLOAD_PIXELS: int = 16_000_000
    VMI_MAX_UPLOAD_COUNT: int = 3
    VMI_RETENTION_DAYS: int = 7
    VMI_AUTO_QUEUE_MAX: int = 16
    VMI_MANUAL_QUEUE_MAX: int = 8
    VMI_QUEUE_MAX: int = 32
    VMI_MAX_CONCURRENT_JOBS: int = 1
    VMI_MAX_JOB_PAYLOAD_BYTES: int = 65536
    VMI_JOB_MAX_RETRIES: int = 2
    VMI_SNAPSHOT_MAX_AGE_SECONDS: float = 3600.0
    VMI_MAX_CONCURRENT_RENDERS: int = 1
    VMI_MAX_CONCURRENT_AI: int = 1
    VMI_CPU_LOAD_LIMIT_RATIO: float = 0.85
    VMI_MIN_FREE_MEMORY_MB: int = 512
    # Vision AI provider settings (server-side only)
    VMI_VISION_PROVIDER: str = "gemini"
    GEMINI_API_KEY: str = ""
    GEMINI_VISION_MODEL: str = "gemini-2.5-flash"
    VMI_ALT_VISION_BASE_URL: str = ""
    VMI_ALT_VISION_API_KEY: str = ""
    VMI_ALT_VISION_MODEL: str = ""
    VMI_AI_TIMEOUT_SECONDS: float = 20.0
    VMI_AI_MAX_RETRIES: int = 2
    VMI_AI_RPM_LIMIT: int = 10
    VMI_AI_RPD_LIMIT: int = 250
    VMI_CIRCUIT_BREAKER_THRESHOLD: int = 3
    VMI_CIRCUIT_BREAKER_COOLDOWN_SECONDS: float = 120.0

    @model_validator(mode="after")
    def validate_security_config(self):
        if self.SHARED_INDEX_LIVE_ONLY_ISOLATION_PROFILE:
            if not self.SHARED_INDEX_OWNER_LOCK.strip():
                raise ValueError("live-only isolation requires the exclusive owner lease")
            if not self.SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED:
                raise ValueError("live-only isolation requires durable observation journaling")
            if self.SHARED_INDEX_EXPORT_SNAPSHOT_PATH.strip():
                raise ValueError("live-only isolation cannot start an external replay publisher")
            if self.BACKTESTING_ENABLED or self.BACKTEST_CONTRACT_MASTER_AUTO_SYNC:
                raise ValueError("live-only isolation cannot enable automated historical work")
            if self.SHARED_INDEX_SEGMENTED_SPOOL_ENABLED or self.SHARED_INDEX_EMBEDDED_RECEIPT_ADMISSION_ENABLED:
                raise ValueError("live-only isolation requires the existing single-spool format and exclusive recorder")
            self.SHARED_INDEX_RECORDER_PROCESS_ENABLED = True
            self.SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED = True
            self.SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED = True
        if self.environment.strip().lower() != "development":
            if len(self.SECRET_KEY) < 32:
                raise ValueError("SECRET_KEY must be set and at least 32 characters in non-development environments")
        if self.SHOONYA_MARKET_DATA_ENABLED:
            missing = [
                name for name, value in (
                    ("SHOONYA_UID", self.SHOONYA_UID),
                    ("SHOONYA_ACTID", self.SHOONYA_ACTID),
                    ("SHOONYA_ACCESS_TOKEN", self.SHOONYA_ACCESS_TOKEN),
                ) if not str(value or "").strip()
            ]
            if missing:
                raise ValueError("Shoonya market data enabled but credentials are missing: " + ", ".join(missing))
        if not 1 <= self.SHOONYA_MARKET_DATA_MAX_TOKENS <= 500:
            raise ValueError("SHOONYA_MARKET_DATA_MAX_TOKENS must be between 1 and 500")
        if self.SHOONYA_MARKET_DATA_DISPATCH_QUEUE_MAX < 1:
            raise ValueError("SHOONYA_MARKET_DATA_DISPATCH_QUEUE_MAX must be positive")
        if self.SHOONYA_MARKET_DATA_RECONNECT_MIN_SECONDS <= 0:
            raise ValueError("SHOONYA_MARKET_DATA_RECONNECT_MIN_SECONDS must be positive")
        if self.SHOONYA_MARKET_DATA_RECONNECT_MAX_SECONDS < self.SHOONYA_MARKET_DATA_RECONNECT_MIN_SECONDS:
            raise ValueError("SHOONYA_MARKET_DATA_RECONNECT_MAX_SECONDS must be >= minimum")
        if self.SHOONYA_MARKET_DATA_AUTH_TIMEOUT_SECONDS <= 0:
            raise ValueError("SHOONYA_MARKET_DATA_AUTH_TIMEOUT_SECONDS must be positive")
        if self.SHOONYA_MARKET_DATA_FRAME_TIMEOUT_SECONDS <= 3.0:
            raise ValueError("SHOONYA_MARKET_DATA_FRAME_TIMEOUT_SECONDS must be greater than the 3-second heartbeat interval")
        for name in (
            "API_HTTP_MAX_INFLIGHT", "API_READINESS_MAX_INFLIGHT", "API_LIVENESS_MAX_INFLIGHT",
            "API_DASHBOARD_WS_MAX_CLIENTS", "API_PAGE_WS_MAX_CLIENTS", "API_OTHER_WS_MAX_CLIENTS",
        ):
            if not 1 <= getattr(self, name) <= 256:
                raise ValueError(f"{name} must be between 1 and 256")
        return self

    model_config = ConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


settings = Settings()


