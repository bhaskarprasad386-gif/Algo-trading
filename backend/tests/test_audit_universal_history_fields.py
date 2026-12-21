"""Offline-only historical completeness audit tests."""
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from scripts.audit_universal_history_fields import inventory


def test_missing_tables_reported_not_invented():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "closed.sqlite3"
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE data_catalog(source TEXT, instrument TEXT, timeframe TEXT,"
                       "timestamp_ns INTEGER,sequence INTEGER,payload_json TEXT,"
                       "payload_hash TEXT,ingested_at_ns INTEGER)")
            db.execute("INSERT INTO data_catalog(source,instrument) VALUES('shared-index-runner','NIFTY')")
        result = inventory(path)
        assert result["tables"]["data_catalog"]["rows"] == 1
        assert result["tables"]["data_catalog"]["non_null_rows_by_field"]["source"] == 1
        assert result["tables"]["data_catalog"]["non_null_rows_by_field"]["payload_json"] == 0
        assert result["tables"]["iv_option_observations"]["status"] == "MISSING_TABLE"


def test_active_sidecar_refused():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "closed.sqlite3"
        sqlite3.connect(path).close()
        Path(str(path) + "-wal").write_bytes(b"")
        with pytest.raises(ValueError, match="sidecar"):
            inventory(path)
