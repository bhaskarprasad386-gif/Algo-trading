from sqlalchemy import inspect, text

from app.core.database import engine

NATIVE_IV_OBSERVATION_COLUMNS: dict[str, str] = {
    "native_iv_capture_digest": "VARCHAR(128)",
    "iv_change_since_prev": "FLOAT",
    "iv_interval_seconds": "FLOAT",
}

REQUIRED_IV_OPTION_OBSERVATION_COLUMNS: tuple[str, ...] = (
    "id",
    "token",
    "underlying",
    "expiry",
    "strike",
    "option_type",
    "source_timestamp_ns",
    "spot_timestamp_ns",
    "spot_price",
    "sampled_at_ns",
    "iv",
    "iv_source",
    "observation_kind",
    "iv_timestamp_ns",
    "oi",
    "oi_timestamp_ns",
    "bid",
    "ask",
    "ltp",
    "mark",
    "volume",
    *NATIVE_IV_OBSERVATION_COLUMNS.keys(),
)


def _migrate_iv_option_observations(connection, *, create_table: bool) -> list[str]:
    """Ensure iv_option_observations has all required legacy + Native IV columns and indexes."""
    if create_table:
        observation_id_type = "SERIAL" if connection.dialect.name == "postgresql" else "INTEGER"
        connection.execute(text(f"""
            CREATE TABLE IF NOT EXISTS iv_option_observations (
                id {observation_id_type} PRIMARY KEY,
                token VARCHAR(64) NOT NULL,
                underlying VARCHAR(32) NOT NULL,
                expiry VARCHAR(32) NOT NULL,
                strike FLOAT NOT NULL,
                option_type VARCHAR(2) NOT NULL,
                source_timestamp_ns BIGINT NOT NULL,
                spot_timestamp_ns BIGINT NOT NULL,
                spot_price FLOAT,
                sampled_at_ns BIGINT NOT NULL,
                iv FLOAT,
                iv_source VARCHAR(24) NOT NULL DEFAULT 'LOCAL_MODEL',
                observation_kind VARCHAR(24),
                iv_timestamp_ns BIGINT,
                oi BIGINT,
                oi_timestamp_ns BIGINT,
                bid FLOAT,
                ask FLOAT,
                ltp FLOAT,
                mark FLOAT,
                volume BIGINT,
                native_iv_capture_digest VARCHAR(128),
                iv_change_since_prev FLOAT,
                iv_interval_seconds FLOAT
            )
        """))

    observation_columns = {column["name"] for column in inspect(connection).get_columns("iv_option_observations")}
    added: list[str] = []
    if "spot_price" not in observation_columns:
        connection.execute(text("ALTER TABLE iv_option_observations ADD COLUMN spot_price FLOAT"))
        added.append("spot_price")
    if "iv_source" not in observation_columns:
        connection.execute(text("ALTER TABLE iv_option_observations ADD COLUMN iv_source VARCHAR(24) NOT NULL DEFAULT 'LOCAL_MODEL'"))
        added.append("iv_source")
    if "oi_timestamp_ns" not in observation_columns:
        # Legacy rows cannot prove when their retained OI was observed.
        # Leave NULL and require a fresh broker OI tick before using them.
        connection.execute(text("ALTER TABLE iv_option_observations ADD COLUMN oi_timestamp_ns BIGINT"))
        added.append("oi_timestamp_ns")
    if "iv_timestamp_ns" not in observation_columns:
        # Broker Greeks carry a response-capture timestamp distinct from
        # the option quote exchange timestamp. Legacy unknown timestamps
        # stay NULL rather than being invented from sampled_at_ns.
        connection.execute(text("ALTER TABLE iv_option_observations ADD COLUMN iv_timestamp_ns BIGINT"))
        added.append("iv_timestamp_ns")
    if "observation_kind" not in observation_columns:
        # Add a nullable provenance field without rewriting old history.
        connection.execute(text("ALTER TABLE iv_option_observations ADD COLUMN observation_kind VARCHAR(24)"))
        added.append("observation_kind")
    for name, sql_type in NATIVE_IV_OBSERVATION_COLUMNS.items():
        if name not in observation_columns:
            connection.execute(text(f"ALTER TABLE iv_option_observations ADD COLUMN {name} {sql_type}"))
            added.append(name)

    connection.execute(text(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_iv_option_observation_source "
        "ON iv_option_observations (token, source_timestamp_ns)"
    ))
    connection.execute(text(
        "CREATE INDEX IF NOT EXISTS ix_iv_option_observation_contract_time "
        "ON iv_option_observations (underlying, expiry, token, source_timestamp_ns)"
    ))
    connection.execute(text(
        "CREATE INDEX IF NOT EXISTS ix_iv_option_observation_expiry_time "
        "ON iv_option_observations (underlying, expiry, source_timestamp_ns)"
    ))
    connection.execute(text(
        "CREATE INDEX IF NOT EXISTS ix_iv_option_observation_time "
        "ON iv_option_observations (source_timestamp_ns)"
    ))
    return added


def verify_iv_option_observations_schema(target_engine=None, *, raise_on_unready: bool = False) -> dict:
    """Read-only verification that iv_option_observations matches ORM metadata."""
    db_engine = engine if target_engine is None else target_engine
    with db_engine.connect() as connection:
        inspector = inspect(connection)
        tables = set(inspector.get_table_names())
        if "iv_option_observations" not in tables:
            result = {
                "table_exists": False,
                "column_count": 0,
                "missing_columns": list(REQUIRED_IV_OPTION_OBSERVATION_COLUMNS),
                "ready": False,
            }
        else:
            columns = {column["name"] for column in inspector.get_columns("iv_option_observations")}
            missing = [col for col in REQUIRED_IV_OPTION_OBSERVATION_COLUMNS if col not in columns]
            result = {
                "table_exists": True,
                "column_count": len(columns),
                "missing_columns": missing,
                "ready": not missing,
            }
    if raise_on_unready and not result["ready"]:
        raise RuntimeError(
            f"IV_NATIVE_SCHEMA_NOT_READY: table_exists={result['table_exists']} missing={result['missing_columns']}"
        )
    return result


def run_schema_migrations() -> None:
    """Serialize startup migrations across PostgreSQL application workers."""
    with engine.connect() as connection:
        is_postgresql = connection.dialect.name == "postgresql"
        if is_postgresql:
            connection.execute(text("SELECT pg_advisory_lock(74192831, 1)"))
            connection.commit()
        try:
            _run_schema_migrations(connection)
        finally:
            if is_postgresql:
                connection.execute(text("SELECT pg_advisory_unlock(74192831, 1)"))
                connection.commit()


def _run_schema_migrations(connection) -> None:
    """Apply backward-compatible schema additions using the locked connection."""
    inspector = inspect(connection)
    tables = set(inspector.get_table_names())
    connection.commit()
    if "users" not in tables:
        if "iv_option_observations" in tables:
            with connection.begin():
                _migrate_iv_option_observations(connection, create_table=False)
        return

    columns = {column["name"] for column in inspector.get_columns("users")}
    connection.commit()
    user_columns = columns
    boolean_true = "TRUE" if connection.dialect.name == "postgresql" else "1"
    boolean_false = "FALSE" if connection.dialect.name == "postgresql" else "0"
    generated_id_type = "SERIAL" if connection.dialect.name == "postgresql" else "INTEGER"
    datetime_type = "TIMESTAMP" if connection.dialect.name == "postgresql" else "DATETIME"
    additions = {
        "email": "VARCHAR(320)",
        "mobile_number": "VARCHAR(20)",
        "hashed_password": "VARCHAR(256) DEFAULT ''",
        "full_name": "VARCHAR(256)",
        "is_active": f"BOOLEAN DEFAULT {boolean_true}",
    }

    with connection.begin():
        for name, definition in additions.items():
            if name not in columns:
                connection.execute(text(f"ALTER TABLE users ADD COLUMN {name} {definition}"))
        if "alerts_enabled" not in user_columns:
            connection.execute(text(f"ALTER TABLE users ADD COLUMN alerts_enabled BOOLEAN DEFAULT {boolean_true}"))
        for name, definition in {
            "whatsapp_alerts_enabled": f"BOOLEAN DEFAULT {boolean_true}",
            "telegram_alerts_enabled": f"BOOLEAN DEFAULT {boolean_true}",
            "email_alerts_enabled": f"BOOLEAN DEFAULT {boolean_true}",
            "alert_email": "VARCHAR(320)",
        }.items():
            if name not in columns:
                connection.execute(text(f"ALTER TABLE users ADD COLUMN {name} {definition}"))

        alert_tables = set(inspect(connection).get_table_names())
        if "alert_contacts" not in alert_tables:
            connection.execute(text(f"""
                CREATE TABLE alert_contacts (
                    id {generated_id_type} PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    label VARCHAR(64) NOT NULL DEFAULT 'Primary',
                    mobile_number VARCHAR(32) NOT NULL DEFAULT '',
                    email_address VARCHAR(320),
                    enabled BOOLEAN NOT NULL DEFAULT {boolean_true},
                    sms_enabled BOOLEAN NOT NULL DEFAULT {boolean_false},
                    app_enabled BOOLEAN NOT NULL DEFAULT {boolean_true},
                    whatsapp_enabled BOOLEAN NOT NULL DEFAULT {boolean_false},
                    telegram_enabled BOOLEAN NOT NULL DEFAULT {boolean_false},
                    telegram_chat_id VARCHAR(128) NOT NULL DEFAULT '',
                    email_enabled BOOLEAN NOT NULL DEFAULT {boolean_false},
                    created_at {datetime_type} NOT NULL,
                    updated_at {datetime_type} NOT NULL
                )
            """))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_alert_contacts_user ON alert_contacts (user_id, id)"))
        alert_contact_columns = {column["name"] for column in inspect(connection).get_columns("alert_contacts")}
        for name, definition in {
            "email_address": "VARCHAR(320)",
            "telegram_enabled": f"BOOLEAN DEFAULT {boolean_false}",
            "telegram_chat_id": "VARCHAR(128) DEFAULT ''",
        }.items():
            if name not in alert_contact_columns:
                connection.execute(text(f"ALTER TABLE alert_contacts ADD COLUMN {name} {definition}"))

        if "alert_rules" in alert_tables:
            alert_columns = {column["name"] for column in inspect(connection).get_columns("alert_rules")}
            for name, definition in {
                "name": "VARCHAR(128) DEFAULT 'Unnamed Alert'",
                "metric": "VARCHAR(32) DEFAULT 'gross_profit'",
                "operator": "VARCHAR(2) DEFAULT '>='",
                "threshold": "FLOAT DEFAULT 0.0",
            }.items():
                if name not in alert_columns:
                    connection.execute(text(f"ALTER TABLE alert_rules ADD COLUMN {name} {definition}"))

        account_tables = set(inspect(connection).get_table_names())
        if "trading_accounts" in account_tables:
            account_columns = {column["name"] for column in inspect(connection).get_columns("trading_accounts")}
            if "realized_pnl" not in account_columns:
                connection.execute(text("ALTER TABLE trading_accounts ADD COLUMN realized_pnl FLOAT DEFAULT 0.0"))
            if "initial_virtual_balance" not in account_columns:
                connection.execute(text("ALTER TABLE trading_accounts ADD COLUMN initial_virtual_balance FLOAT DEFAULT 10000000.0"))
                connection.execute(text(f"""
                    UPDATE trading_accounts
                    SET initial_virtual_balance =
                        virtual_balance
                        - COALESCE(realized_pnl, 0.0)
                        + COALESCE((
                            SELECT SUM(ABS(p.quantity) * p.average_price)
                            FROM positions p
                            WHERE p.user_id = trading_accounts.user_id
                              AND p.is_paper = {boolean_true}
                              AND p.quantity != 0
                        ), 0.0)
                """))
            if "initial_balance_source" not in account_columns:
                connection.execute(text("ALTER TABLE trading_accounts ADD COLUMN initial_balance_source VARCHAR(32) DEFAULT 'MIGRATED_INFERRED'"))

        if "orders" in account_tables:
            order_columns = {column["name"] for column in inspect(connection).get_columns("orders")}
            for name, definition in {
                "user_id": "INTEGER",
                "price": "FLOAT",
                "pnl": "FLOAT",
                "order_type": "VARCHAR(16) DEFAULT 'MARKET'",
                "trigger_price": "FLOAT",
                "filled_quantity": "INTEGER DEFAULT 0",
                "average_fill_price": "FLOAT",
                "time_in_force": "VARCHAR(16) DEFAULT 'DAY'",
                "fill_id": "VARCHAR(128)",
                "audit_hash": "VARCHAR(64)",
                "previous_audit_hash": "VARCHAR(64)",
            }.items():
                if name not in order_columns:
                    connection.execute(text(f"ALTER TABLE orders ADD COLUMN {name} {definition}"))

        if "positions" in account_tables:
            position_columns = {column["name"] for column in inspect(connection).get_columns("positions")}
            for name, definition in {"user_id": "INTEGER", "stop_loss": "FLOAT", "target": "FLOAT"}.items():
                if name not in position_columns:
                    connection.execute(text(f"ALTER TABLE positions ADD COLUMN {name} {definition}"))

        if "password_reset_tokens" not in account_tables:
            connection.execute(text(f"""
                CREATE TABLE password_reset_tokens (
                    id {generated_id_type} PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    token_hash VARCHAR(64) NOT NULL UNIQUE,
                    expires_at {datetime_type} NOT NULL,
                    used_at {datetime_type},
                    created_at {datetime_type} NOT NULL
                )
            """))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_password_reset_tokens_user ON password_reset_tokens (user_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_password_reset_tokens_expires ON password_reset_tokens (expires_at)"))
        connection.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ix_password_reset_tokens_token_hash ON password_reset_tokens (token_hash)"))

        connection.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ix_users_email ON users (email)"))
        connection.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ix_users_mobile_number ON users (mobile_number)"))
        # Durable IV observations are isolated from all other scanner histories.
        # Source-time uniqueness makes retries idempotent across sampler restarts.
        # PostgreSQL needs SERIAL for generated integer primary keys; SQLite
        # uses INTEGER PRIMARY KEY backed by rowid.
        _migrate_iv_option_observations(connection, create_table=True)

        # Separate operational Telegram notices: one durable row per stream/day.
        # Run DDL under the existing startup advisory lock, before create_all.
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS iv_session_notices (
                session_date VARCHAR(10) NOT NULL,
                stream VARCHAR(32) NOT NULL,
                status VARCHAR(24) NOT NULL,
                attempts INTEGER NOT NULL,
                next_attempt_ns BIGINT NOT NULL,
                lease_until_ns BIGINT,
                lease_token VARCHAR(64),
                observed_at_ns BIGINT NOT NULL,
                payload_json TEXT NOT NULL,
                last_error VARCHAR(128) NOT NULL,
                PRIMARY KEY (session_date, stream)
            )
        """))

        # Dedicated source-timestamped spot ticks; never infer this series from option sampling.
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS iv_spot_observations (
                underlying VARCHAR(32) NOT NULL,
                source_timestamp_ns BIGINT NOT NULL,
                price FLOAT NOT NULL,
                received_at_ns BIGINT NOT NULL,
                PRIMARY KEY (underlying, source_timestamp_ns)
            )
        """))
        connection.execute(text(
            "CREATE INDEX IF NOT EXISTS ix_iv_spot_observation_time "
            "ON iv_spot_observations (underlying, source_timestamp_ns)"
        ))

        # Durable IV detector transitions are separate from option observations.
        signal_event_id_type = "SERIAL" if connection.dialect.name == "postgresql" else "INTEGER"
        connection.execute(text(f"""
            CREATE TABLE IF NOT EXISTS iv_signal_events (
                id {signal_event_id_type} PRIMARY KEY,
                stream_id VARCHAR(32) NOT NULL,
                underlying VARCHAR(32) NOT NULL,
                expiry_type VARCHAR(16) NOT NULL,
                state VARCHAR(16) NOT NULL,
                direction VARCHAR(8) NOT NULL,
                event_timestamp_ns BIGINT NOT NULL,
                source_timestamp_ns BIGINT,
                spot_timestamp_ns BIGINT,
                spot_price FLOAT,
                volume_ratio FLOAT,
                premium_change_pct FLOAT,
                iv_change_points FLOAT,
                spot_change_pct FLOAT,
                contracts_confirming INTEGER NOT NULL DEFAULT 0,
                qualifying_tokens TEXT NOT NULL DEFAULT '[]',
                reason TEXT NOT NULL DEFAULT ''
            )
        """))
        connection.execute(text(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_iv_signal_event_identity "
            "ON iv_signal_events (stream_id, state, direction, event_timestamp_ns)"
        ))
        connection.execute(text(
            "CREATE INDEX IF NOT EXISTS ix_iv_signal_event_time "
            "ON iv_signal_events (underlying, event_timestamp_ns)"
        ))

        # A broker fill can be retried, but the same user/fill identity must
        # never create a second cash/P&L mutation. Nullable keeps legacy orders valid.
        final_tables = set(inspect(connection).get_table_names())
        if "orders" in final_tables:
            connection.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS uq_orders_user_fill_id ON orders (user_id, fill_id)"))
            connection.execute(text("CREATE INDEX IF NOT EXISTS ix_orders_audit_hash ON orders (audit_hash)"))
            connection.execute(text("CREATE INDEX IF NOT EXISTS ix_orders_user_audit_chain ON orders (user_id, id, audit_hash, previous_audit_hash)"))
            connection.execute(text("CREATE INDEX IF NOT EXISTS ix_orders_user_id ON orders (user_id)"))
        if "positions" in final_tables:
            connection.execute(text("CREATE INDEX IF NOT EXISTS ix_positions_user_id ON positions (user_id)"))


        # Notification lease ownership is nullable for safe upgrades of existing outbox rows.
        current_tables = set(inspect(connection).get_table_names())
        if "iv_early_entry_notification_outbox" in current_tables:
            outbox_columns = {column["name"] for column in inspect(connection).get_columns("iv_early_entry_notification_outbox")}
            if "lease_token" not in outbox_columns:
                connection.execute(text("ALTER TABLE iv_early_entry_notification_outbox ADD COLUMN lease_token VARCHAR(64)"))
