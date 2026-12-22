"""Regression coverage for explicit IV schema migration."""
import sqlite3

import pytest

from app.scanner.iv_skew_flip.native_iv_migrate import migrate


def make_db(path):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE iv_option_observations (id INTEGER PRIMARY KEY, token TEXT)")
        db.execute("INSERT INTO iv_option_observations VALUES (1, 'NIFTY')")


def test_dry_run_is_nonmutating(tmp_path):
    path = tmp_path / "db.sqlite3"
    make_db(path)
    original = path.read_bytes()
    result = migrate(path, tmp_path)
    assert result["status"] == "DRY_RUN"
    assert len(result["missing"]) == 3
    assert path.read_bytes() == original


def test_migration_creates_consistent_backup_and_preserves_rows(tmp_path):
    path = tmp_path / "db.sqlite3"
    backup_dir = tmp_path / "backups"
    backup_dir.mkdir()
    make_db(path)
    result = migrate(path, backup_dir, apply=True)
    assert result["status"] == "MIGRATED"
    assert len(result["added"]) == 3
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT token FROM iv_option_observations").fetchone() == ("NIFTY",)
        assert len(db.execute("PRAGMA table_info(iv_option_observations)").fetchall()) == 5
    with sqlite3.connect(result["backup"]) as db:
        assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
        assert len(db.execute("PRAGMA table_info(iv_option_observations)").fetchall()) == 2
        assert db.execute("SELECT token FROM iv_option_observations").fetchone() == ("NIFTY",)
    assert migrate(path, backup_dir, apply=True)["status"] == "ALREADY_READY"


def test_missing_table_rejected(tmp_path):
    path = tmp_path / "db.sqlite3"
    sqlite3.connect(path).close()
    with pytest.raises(RuntimeError, match="IV_SCHEMA_TABLE_MISSING"):
        migrate(path, tmp_path, apply=True)


def test_insufficient_disk_blocks_before_backup(tmp_path, monkeypatch):
    from collections import namedtuple
    from app.scanner.iv_skew_flip import native_iv_migrate

    path = tmp_path / "db.sqlite3"
    backup_dir = tmp_path / "backups"
    backup_dir.mkdir()
    make_db(path)
    Usage = namedtuple("Usage", "total used free")
    monkeypatch.setattr(native_iv_migrate.shutil, "disk_usage",
                        lambda _: Usage(1024, 1024, 0))
    with pytest.raises(RuntimeError, match="IV_BACKUP_INSUFFICIENT_FREE_SPACE"):
        migrate(path, backup_dir, apply=True)
    assert not list(backup_dir.iterdir())
    with sqlite3.connect(path) as db:
        assert len(db.execute("PRAGMA table_info(iv_option_observations)").fetchall()) == 2


def test_failed_backup_removes_partial_snapshot(tmp_path, monkeypatch):
    from app.scanner.iv_skew_flip import native_iv_migrate

    path = tmp_path / "db.sqlite3"
    backup_dir = tmp_path / "backups"
    backup_dir.mkdir()
    make_db(path)
    original = native_iv_migrate.sqlite3.connect
    calls = {"count": 0}

    class BrokenReader:
        def __init__(self, connection):
            self.connection = connection

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.connection.close()

        def backup(self, destination, **kwargs):
            destination.execute("CREATE TABLE partial (id INTEGER)")
            raise sqlite3.OperationalError("simulated interrupted backup")

    def broken_connect(*args, **kwargs):
        connection = original(*args, **kwargs)
        calls["count"] += 1
        # First connection is preflight; second is the backup reader.
        if calls["count"] == 2:
            return BrokenReader(connection)
        return connection

    monkeypatch.setattr(native_iv_migrate.sqlite3, "connect", broken_connect)
    with pytest.raises(sqlite3.OperationalError, match="simulated interrupted"):
        migrate(path, backup_dir, apply=True)
    assert not list(backup_dir.iterdir())
    with original(path) as db:
        assert len(db.execute("PRAGMA table_info(iv_option_observations)").fetchall()) == 2
