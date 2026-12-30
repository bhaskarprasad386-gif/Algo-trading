"""Read-only IV native metadata migration preflight.

Run from backend/: python -m app.scanner.iv_skew_flip.native_iv_preflight
This tool never changes the production database or starts a scanner.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import shutil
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


def inspect_spool_rollout(database: str | Path, directory: str | Path) -> dict:
    """Read-only release qualification matching attachment identity checks.

    The service may provision its StateDirectory at startup; inspect the
    existing parent filesystem if the final directory is not yet present.
    No database, spool, index or directory is created here.
    """
    target = Path(database).resolve(strict=True)
    spool_dir = Path(directory).resolve()
    connection = sqlite3.connect(target.as_uri() + "?mode=ro", uri=True, timeout=3)
    try:
        connection.execute("PRAGMA query_only=ON")
        unique = False
        for row in connection.execute('PRAGMA index_list("iv_option_observations")'):
            if row[2] and not row[4]:
                name = str(row[1]).replace('"', '""')
                columns = connection.execute(f'PRAGMA index_info("{name}")').fetchall()
                if [column[2] for column in columns] == ["token", "source_timestamp_ns"]:
                    unique = True
                    break
    finally:
        connection.close()
    filesystem = spool_dir if spool_dir.exists() else spool_dir.parent
    usable_directory = filesystem.is_dir() and spool_dir != target.parent
    free = shutil.disk_usage(filesystem).free if usable_directory else 0
    paths = [spool_dir / f"{index}-native-iv.sqlite3" for index in ("nifty", "banknifty")]
    distinct_paths = len({path.resolve() for path in paths}) == 2 and all(
        path.resolve() != target and path.resolve().parent == spool_dir
        and (not path.exists() or path.is_file()) for path in paths
    )
    return {
        "source_unique_index": unique,
        "spool_directory": str(spool_dir),
        "spool_directory_usable": usable_directory,
        "spool_paths_distinct": distinct_paths,
        "spool_free_bytes": free,
        "spool_rollout_ready": bool(unique and usable_directory and distinct_paths and free >= 512 * 1024 * 1024),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="./algo_trading.db")
    parser.add_argument("--quick-check", action="store_true")
    parser.add_argument("--row-counts", action="store_true")
    parser.add_argument("--spool-directory", help="also qualify isolated live IV spool rollout (read only)")
    args = parser.parse_args()
    try:
        result = inspect_database(
            args.database,
            quick_check=args.quick_check,
            row_counts=args.row_counts,
        )
        if args.spool_directory is not None:
            result.update(inspect_spool_rollout(args.database, args.spool_directory))
            result["ready"] = result["ready"] and result["spool_rollout_ready"]
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(json.dumps({"ready": False, "error": type(exc).__name__}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result["ready"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

