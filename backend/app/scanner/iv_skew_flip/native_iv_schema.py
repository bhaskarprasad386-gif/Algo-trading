"""Explicit additive schema migration for native IV metadata.

Never invoked automatically by the live scanner.
Run only against a reviewed database connection.
"""
from __future__ import annotations

from sqlalchemy import text

COLUMNS = {
    "native_iv_capture_digest": "VARCHAR(128)",
    "iv_change_since_prev": "FLOAT",
    "iv_interval_seconds": "FLOAT",
}


def ensure_native_iv_columns(engine) -> list[str]:
    """Add missing nullable SQLite columns without deleting existing rows."""
    if engine.dialect.name != "sqlite":
        raise RuntimeError("IV_SCHEMA_MIGRATION_SQLITE_ONLY")

    with engine.begin() as conn:
        existing = {
            row[1]
            for row in conn.execute(
                text("PRAGMA table_info(iv_option_observations)")
            )
        }

        if not existing:
            raise RuntimeError("IV_SCHEMA_TABLE_MISSING")

        added = []

        for name, sql_type in COLUMNS.items():
            if name in existing:
                continue

            conn.execute(
                text(
                    f"ALTER TABLE iv_option_observations "
                    f"ADD COLUMN {name} {sql_type}"
                )
            )
            added.append(name)

        return added
