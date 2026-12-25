"""Read-only IV native metadata migration preflight.

Run from backend/: python -m app.scanner.iv_skew_flip.native_iv_preflight
This tool never changes the production database or starts a scanner.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

REQUIRED_COLUMNS = {
    "native_iv_capture_digest": "VARCHAR(128)",
    "iv_change_since_prev": "FLOAT",
    "iv_interval_seconds": "FLOAT",
}
TABLE = "iv_option_observations"


def _sidecar_wal_bytes(target: Path) -> int:
    wal = Path(f"{target}-wal")
    try:
        return wal.stat().st_size if wal.is_file() else 0
    except OSError:
        return 0


def inspect_database(
    path: str | Path,
    *,
    quick_check: bool = False,
    row_counts: bool = False,
) -> dict:
    target = Path(path).resolve(strict=True)
    if not target.is_file():
        raise ValueError("IV_DATABASE_NOT_A_FILE")
    db_bytes = target.stat().st_size
    wal_bytes = _sidecar_wal_bytes(target)
    # SQLite mode=ro prevents writes and will not create a missing DB.
    connection = sqlite3.connect(target.as_uri() + "?mode=ro", uri=True, timeout=3)
    try:
        connection.execute("PRAGMA query_only=ON")
        tables = connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (TABLE,)
        ).fetchall()
        extra: dict = {}
        if quick_check:
            check = connection.execute("PRAGMA quick_check(1)").fetchone()
            extra["quick_check"] = check[0] if check else "unknown"
        if not tables:
            return {
                "database": str(target),
                "table_exists": False,
                "missing_columns": list(REQUIRED_COLUMNS),
                "ready": False,
                "db_bytes": db_bytes,
                "wal_bytes": wal_bytes,
                **extra,
            }
        columns = {row[1] for row in connection.execute(
            'PRAGMA table_info("iv_option_observations")'
        )}
        missing = [name for name in REQUIRED_COLUMNS if name not in columns]
        if row_counts and {"underlying", "iv_source", "source_timestamp_ns"} <= columns:
            counts = connection.execute(
                "SELECT underlying, COALESCE(iv_source, 'NULL'), COUNT(*), "
                "MIN(source_timestamp_ns), MAX(source_timestamp_ns) "
                "FROM iv_option_observations GROUP BY underlying, iv_source ORDER BY underlying, iv_source"
            ).fetchall()
            extra["row_summary"] = [
                {
                    "underlying": row[0],
                    "iv_source": row[1],
                    "rows": row[2],
                    "min_source_timestamp_ns": row[3],
                    "max_source_timestamp_ns": row[4],
                }
                for row in counts
            ]
        return {
            "database": str(target),
            "table_exists": True,
            "column_count": len(columns),
            "missing_columns": missing,
            "ready": not missing,
            "db_bytes": db_bytes,
            "wal_bytes": wal_bytes,
            **extra,
        }
    finally:
        connection.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="./algo_trading.db")
    parser.add_argument("--quick-check", action="store_true")
    parser.add_argument("--row-counts", action="store_true")
    args = parser.parse_args()
    try:
        result = inspect_database(
            args.database,
            quick_check=args.quick_check,
            row_counts=args.row_counts,
        )
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(json.dumps({"ready": False, "error": type(exc).__name__}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result["ready"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
