"""Regression coverage for the opt-in IV durable spool primitive."""
import sqlite3

import pytest

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool, SpoolCapacityError, SpoolIdentityConflictError


def test_spool_survives_reopen_and_preserves_fifo(tmp_path):
    path = tmp_path / "iv-spool.sqlite3"
    spool = DurableIVSpool(path)
    assert spool.append("CE:100", {"iv": 0.12})
    assert spool.append("PE:101", {"iv": 0.13})
    assert not spool.append("CE:100", {"iv": 0.12})
    with pytest.raises(SpoolIdentityConflictError):
        spool.append("CE:100", {"iv": 0.99})
    reopened = DurableIVSpool(path)
    rows = reopened.peek()
    assert [row[1] for row in rows] == ["CE:100", "PE:101"]
    assert rows[0][2]["iv"] == 0.12
    assert reopened.acknowledge([rows[0][0]]) == 1
    assert [row[1] for row in DurableIVSpool(path).peek()] == ["PE:101"]


def test_capacity_rejection_is_explicit_and_does_not_evict(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db", max_pending=1)
    assert spool.append("a", {"value": 1})
    with pytest.raises(SpoolCapacityError):
        spool.append("b", {"value": 2})
    assert not spool.append("a", {"value": 1})
    with pytest.raises(SpoolIdentityConflictError):
        spool.append("a", {"value": 3})
    assert spool.pending_count() == 1
    assert spool.peek()[0][2] == {"value": 1}


def test_unacknowledged_rows_remain_after_restart(tmp_path):
    path = tmp_path / "spool.db"
    spool = DurableIVSpool(path)
    spool.append("a", {"source_timestamp_ns": 42})
    assert DurableIVSpool(path).peek()[0][1] == "a"


def test_rejects_invalid_payload_and_batch_limit(tmp_path):
    spool = DurableIVSpool(tmp_path / "spool.db")
    with pytest.raises(ValueError):
        spool.append("", {})
    with pytest.raises(ValueError):
        spool.append("nan", {"iv": float("nan")})
    with pytest.raises(ValueError):
        spool.peek(0)
    assert spool.pending_count() == 0


def test_capacity_snapshot_is_read_only_and_reports_pressure(tmp_path):
    spool = DurableIVSpool(tmp_path / "capacity.db", max_pending=2)
    assert spool.capacity_snapshot() == {
        "pending": 0, "max_pending": 2, "remaining": 2, "at_capacity": False,
    }
    spool.append("a:1", {"iv": 1.0})
    spool.append("b:2", {"iv": 2.0})
    assert spool.capacity_snapshot() == {
        "pending": 2, "max_pending": 2, "remaining": 0, "at_capacity": True,
    }
    assert DurableIVSpool(tmp_path / "capacity.db", max_pending=2).pending_count() == 2
