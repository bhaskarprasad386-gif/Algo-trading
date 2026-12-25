"""Explicit, fail-closed native IV schema migration with online backup.

Run from backend/:
  python -m app.scanner.iv_skew_flip.native_iv_migrate --database ./algo_trading.db --backup-dir /safe/backup
Default is dry-run. --apply requires a verified SQLite online backup first.
Do not run during live trading; this utility never restarts services.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
from pathlib import Path
import sqlite3
import tempfile

from .native_iv_preflight import REQUIRED_COLUMNS, TABLE, inspect_database


def _sidecar_wal_bytes(source: Path) -> int:
    wal = Path(f"{source}-wal")
    try:
        return wal.stat().st_size if wal.is_file() else 0
    except OSError:
        return 0


def migrate(path: str | Path, backup_dir: str | Path, *, apply: bool = False) -> dict:
    source = Path(path).resolve(strict=True)
    status = inspect_database(source)
    if not status["table_exists"]:
        raise RuntimeError("IV_SCHEMA_TABLE_MISSING")
    source_bytes = source.stat().st_size
    wal_bytes = _sidecar_wal_bytes(source)
    effective_bytes = source_bytes + wal_bytes
    required_bytes = effective_bytes + max(256 * 1024 * 1024, effective_bytes // 10)
    if not status["missing_columns"]:
        return {
            "status": "ALREADY_READY",
            "added": [],
            "backup": None,
            "source_bytes": source_bytes,
            "wal_bytes": wal_bytes,
            "required_bytes": required_bytes,
        }
    if not apply:
        return {
            "status": "DRY_RUN",
            "missing": status["missing_columns"],
            "source_bytes": source_bytes,
            "wal_bytes": wal_bytes,
            "required_bytes": required_bytes,
        }
    backup_directory = Path(backup_dir).resolve(strict=True)
    if not backup_directory.is_dir():
        raise RuntimeError("IV_BACKUP_DIRECTORY_MISSING")
    if source.parent == backup_directory:
        raise RuntimeError("IV_BACKUP_MUST_BE_SEPARATE_DIRECTORY")
    # The backup API writes a complete SQLite snapshot merging committed WAL
    # frames into the backup file. Factor both main DB and -wal into required
    # headroom so a multi-GB uncheckpointed WAL never fills the live VPS disk.
    free_bytes = shutil.disk_usage(backup_directory).free
    if free_bytes < required_bytes:
        raise RuntimeError("IV_BACKUP_INSUFFICIENT_FREE_SPACE")
    # Do not overwrite an earlier backup. The SQLite backup API captures a
    # transactionally consistent snapshot even if the source uses WAL.
    fd, name = tempfile.mkstemp(prefix="iv-before-migration-", suffix=".sqlite3",
                                dir=backup_directory)
    os.close(fd)
    backup = Path(name)
    backup_verified = False
    try:
        with sqlite3.connect(f"{source.as_uri()}?mode=ro", uri=True, timeout=15) as reader:
            with sqlite3.connect(backup, timeout=15) as writer:
                reader.backup(writer, pages=256, sleep=0.1)
                check = writer.execute("PRAGMA quick_check").fetchone()
                if check is None or check[0] != "ok":
                    raise RuntimeError("IV_BACKUP_INTEGRITY_FAILED")
                snapshot = writer.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
                    (TABLE,),
                ).fetchone()
                if not snapshot:
                    raise RuntimeError("IV_BACKUP_TABLE_MISSING")
        backup_verified = True
        with sqlite3.connect(source, timeout=15) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                columns = {r[1] for r in db.execute(
                    'PRAGMA table_info("iv_option_observations")'
                )}
                if not columns:
                    raise RuntimeError("IV_SCHEMA_TABLE_MISSING")
                added = []
                for col, sql_type in REQUIRED_COLUMNS.items():
                    if col not in columns:
                        db.execute(f'ALTER TABLE "{TABLE}" ADD COLUMN "{col}" {sql_type}')
                        added.append(col)
                db.commit()
            except BaseException:
                db.rollback()
                raise
        verified = inspect_database(source)
        if not verified["ready"]:
            raise RuntimeError("IV_MIGRATION_POSTCHECK_FAILED")
        return {
            "status": "MIGRATED",
            "added": added,
            "backup": str(backup),
            "source_bytes": source_bytes,
            "wal_bytes": wal_bytes,
            "required_bytes": required_bytes,
            "free_bytes": free_bytes,
        }
    except BaseException:
        # Preserve verified snapshots on migration failure; remove partial
        # copies so they cannot be mistaken for usable restore points.
        if not backup_verified:
            backup.unlink(missing_ok=True)
            for suffix in ('-wal', '-shm'):
                Path(str(backup) + suffix).unlink(missing_ok=True)
        # Never restore over a running database automatically.
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="./algo_trading.db")
    parser.add_argument("--backup-dir", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    try:
        print(json.dumps(migrate(args.database, args.backup_dir, apply=args.apply)))
        return 0
    except (OSError, sqlite3.Error, RuntimeError, ValueError) as exc:
        print(json.dumps({"status": "FAILED", "error": type(exc).__name__}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
