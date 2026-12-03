import math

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

    # Legacy generic live-recorder persistence remains opt-in; Shared Runner tick journaling has its own setting.
    LIVE_MARKET_DATA_PERSISTENCE_ENABLED: bool = False
    # Durable, strategy-neutral journal for every accepted Shared Index Runner tick.
    SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED: bool = True
    SHARED_INDEX_OBSERVATION_JOURNAL_DB: str = "./shared_index_observations.sqlite3"
    SHARED_INDEX_OBSERVATION_QUEUE_MAX: int = 10000
    SHARED_INDEX_OBSERVATION_BATCH_SIZE: int = 250
    SHARED_INDEX_OBSERVATION_FLUSH_SECONDS: float = 0.25
    SHARED_INDEX_OBSERVATION_PUT_TIMEOUT_SECONDS: float = 2.0

    # Heavy options analytics are opt-in and must run outside market-data workers.
    ANALYTICS_PROCESS_ENABLED: bool = False
    ANALYTICS_PROCESS_WORKERS: int = 1
    ANALYTICS_PROCESS_QUEUE_CAPACITY: int = 256
    ANALYTICS_PROCESS_RESULT_CAPACITY: int = 256
    ANALYTICS_PROCESS_MEMORY_LIMIT_MB: int = 512
    ANALYTICS_PROCESS_CPU_TIME_LIMIT_SECONDS: int = 30
    ANALYTICS_PROCESS_RESTART_LIMIT: int = 3
    ANALYTICS_PROCESS_RESTART_BACKOFF_SECONDS: float = 1.0
    ANALYTICS_PROCESS_MAX_PAYLOAD_BYTES: int = 262144
    ANALYTICS_PROCESS_MAX_RESULT_BYTES: int = 262144
    ANALYTICS_PROCESS_CGROUP_PATH: str = ""
    ANALYTICS_PROCESS_CPU_QUOTA_US: int = 50000
    ANALYTICS_PROCESS_CPU_PERIOD_US: int = 100000
    ANALYTICS_PROCESS_STARTUP_TIMEOUT_SECONDS: float = 5.0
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

    @model_validator(mode="after")
    def validate_security_config(self):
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
        if self.ANALYTICS_PROCESS_WORKERS != 1:
            raise ValueError("ANALYTICS_PROCESS_WORKERS must remain 1 until multi-worker ordering and resource budgets are verified")
        for name in ("ANALYTICS_PROCESS_QUEUE_CAPACITY", "ANALYTICS_PROCESS_RESULT_CAPACITY", "ANALYTICS_PROCESS_MEMORY_LIMIT_MB", "ANALYTICS_PROCESS_CPU_TIME_LIMIT_SECONDS", "ANALYTICS_PROCESS_MAX_PAYLOAD_BYTES", "ANALYTICS_PROCESS_MAX_RESULT_BYTES"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if isinstance(self.ANALYTICS_PROCESS_RESTART_LIMIT, bool) or self.ANALYTICS_PROCESS_RESTART_LIMIT < 0:
            raise ValueError("ANALYTICS_PROCESS_RESTART_LIMIT must be non-negative")
        if not math.isfinite(self.ANALYTICS_PROCESS_RESTART_BACKOFF_SECONDS) or self.ANALYTICS_PROCESS_RESTART_BACKOFF_SECONDS < 0:
            raise ValueError("ANALYTICS_PROCESS_RESTART_BACKOFF_SECONDS must be finite and non-negative")
        if self.ANALYTICS_PROCESS_MAX_RESULT_BYTES < 512:
            raise ValueError("ANALYTICS_PROCESS_MAX_RESULT_BYTES must be at least 512")
        if not math.isfinite(self.ANALYTICS_PROCESS_STARTUP_TIMEOUT_SECONDS) or self.ANALYTICS_PROCESS_STARTUP_TIMEOUT_SECONDS <= 0:
            raise ValueError("ANALYTICS_PROCESS_STARTUP_TIMEOUT_SECONDS must be finite and positive")
        if self.ANALYTICS_PROCESS_CPU_QUOTA_US < 1 or self.ANALYTICS_PROCESS_CPU_PERIOD_US < 1:
            raise ValueError("analytics cgroup CPU quota and period must be positive")
        if self.ANALYTICS_PROCESS_CPU_QUOTA_US > self.ANALYTICS_PROCESS_CPU_PERIOD_US:
            raise ValueError("ANALYTICS_PROCESS_CPU_QUOTA_US cannot exceed CPU_PERIOD_US")
        if self.ANALYTICS_PROCESS_ENABLED and not self.ANALYTICS_PROCESS_CGROUP_PATH.strip():
            raise ValueError("ANALYTICS_PROCESS_CGROUP_PATH is required before analytics can be enabled")
        return self

    model_config = ConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


settings = Settings()
