"""Offline archive/legacy audit and crash-safe, non-destructive handoff."""
import fcntl
import json
import os
from pathlib import Path
import sqlite3
from time import time_ns

import pytest

from app.market_data import shared_replay_archive as archive
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from tests.market_data.test_shared_index_external_replay import _journal, _record, _ingest, _wait, _manifest_sequence


def _fixture(tmp_path, *, legacy=False):
    base = tmp_path / "journal.sqlite3"
    if legacy:
        journal = SharedIndexObservationJournal(str(base), spool_path=str(base) + ".spool")
    else:
        journal = _journal(base)
    journal.start()
    try:
        now = time_ns()
        _ingest(journal, [_record(i, now+i) for i in range(5)])
        assert _wait(lambda: journal.recorder_snapshot()["sqlite_committed"] == 5)
        shard = next(tmp_path.glob("journal_????_??_??.sqlite3"))
    finally:
        journal.close()
    directory = tmp_path / "archive"
    directory.mkdir()
    lock = tmp_path / "owner.lock"
    return base, shard, directory, lock


@pytest.mark.parametrize("legacy", [False, True])
def test_archive_seal_and_source_preserved(tmp_path, legacy):
    base, shard, dest, lock = _fixture(tmp_path, legacy=legacy)
    report = archive.verify_shard(base, shard.name, lease_path=lock)
    assert report["records"] == 5
    assert report["receipt_covered"] == (0 if legacy else 5)
    assert report["legacy_unproven_completeness"] == (5 if legacy else 0)
    seal = archive.archive_shard(base, shard.name, dest, lease_path=lock)
    artifact = dest / (shard.name + ".archive.sqlite3")
    assert seal["report"] == report
    assert seal["roster_verified"] is not legacy
    assert archive.verify_archive(artifact) == seal
    assert archive.archive_shard(base, shard.name, dest, lease_path=lock) == seal
    assert shard.is_file()
    assert artifact.stat().st_mode & 0o777 == 0o400


def test_archive_refuses_active_owner_and_unsafe_destination(tmp_path):
    base, shard, dest, lock = _fixture(tmp_path)
    with lock.open("a+b") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(archive.ArchiveIntegrityError, match="owner is active"):
            archive.archive_shard(base, shard.name, dest, lease_path=lock)
    with pytest.raises(ValueError, match="separate"):
        archive.archive_shard(base, shard.name, tmp_path, lease_path=lock)
    assert not list(dest.iterdir())


def test_crash_between_copy_and_seal_is_recoverable(tmp_path, monkeypatch):
    base, shard, dest, lock = _fixture(tmp_path)
    original = archive._install_no_replace
    def interrupted(temporary, destination):
        if destination.name.endswith(".seal.json"):
            raise RuntimeError("simulated crash before seal")
        original(temporary, destination)
    monkeypatch.setattr(archive, "_install_no_replace", interrupted)
    with pytest.raises(RuntimeError, match="simulated crash"):
        archive.archive_shard(base, shard.name, dest, lease_path=lock)
    artifact = dest / (shard.name + ".archive.sqlite3")
    assert artifact.is_file()
    inode = artifact.stat().st_ino
    assert not artifact.with_suffix(artifact.suffix + ".seal.json").exists()
    monkeypatch.setattr(archive, "_install_no_replace", original)
    seal = archive.archive_shard(base, shard.name, dest, lease_path=lock)
    assert artifact.stat().st_ino == inode
    assert archive.verify_archive(artifact) == seal
    assert shard.is_file()


@pytest.mark.parametrize("mutation", ["payload", "receipt", "canonical"])
def test_offline_audit_detects_corruption_before_archive(tmp_path, mutation):
    base, shard, dest, lock = _fixture(tmp_path)
    with sqlite3.connect(shard) as db:
        if mutation == "payload":
            db.execute("UPDATE data_catalog SET payload_json='{}' WHERE sequence=2")
        elif mutation == "receipt":
            db.execute("DELETE FROM shared_replay_receipts WHERE sequence=2")
        else:
            db.execute("DELETE FROM data_catalog WHERE sequence=2")
    with pytest.raises(archive.ArchiveIntegrityError):
        archive.archive_shard(base, shard.name, dest, lease_path=lock)
    assert not list(dest.iterdir())
    assert shard.is_file()


def test_tampered_artifact_never_overwritten(tmp_path):
    base, shard, dest, lock = _fixture(tmp_path)
    archive.archive_shard(base, shard.name, dest, lease_path=lock)
    artifact = dest / (shard.name + ".archive.sqlite3")
    artifact.chmod(0o600)
    with artifact.open("ab") as file:
        file.write(b"tamper")
    size = artifact.stat().st_size
    with pytest.raises(archive.ArchiveIntegrityError, match="bytes"):
        archive.verify_archive(artifact)
    with pytest.raises(archive.ArchiveIntegrityError, match="damaged"):
        archive.archive_shard(base, shard.name, dest, lease_path=lock)
    assert artifact.stat().st_size == size and shard.is_file()


def test_archive_deadline_and_source_identity(tmp_path):
    base, shard, dest, lock = _fixture(tmp_path)
    with pytest.raises(archive.ArchiveIntegrityError, match="deadline"):
        archive.archive_shard(base, shard.name, dest, lease_path=lock, seconds=1e-9)
    assert not list(dest.iterdir())
    with pytest.raises(ValueError, match="configured journal"):
        archive.verify_shard(base, "../outside.sqlite3", lease_path=lock)


def test_retention_cannot_delete_registered_source_even_after_seal(tmp_path):
    from datetime import date
    from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog
    base, shard, dest, lock = _fixture(tmp_path)
    archive.archive_shard(base, shard.name, dest, lease_path=lock)
    # Generic/default catalog caller, not an opted-in journal.
    catalog = DailyMarketDataShardCatalog(base)
    try:
        with pytest.raises(RuntimeError, match="retention is protected"):
            catalog.prune_shards_older_than(retention_days=1, today=date(2099, 1, 1))
    finally:
        catalog.close()
    assert shard.is_file()


def test_archive_registration_retries_after_seal_commit(tmp_path, monkeypatch):
    base, shard, dest, lock = _fixture(tmp_path)
    original = archive._register_verified_copy
    def stop(*args):
        raise RuntimeError("simulated crash after seal before registry")
    monkeypatch.setattr(archive, "_register_verified_copy", stop)
    with pytest.raises(RuntimeError, match="after seal"):
        archive.archive_shard(base, shard.name, dest, lease_path=lock)
    artifact = dest / (shard.name + ".archive.sqlite3")
    seal = archive.verify_archive(artifact)
    monkeypatch.setattr(archive, "_register_verified_copy", original)
    assert archive.archive_shard(base, shard.name, dest, lease_path=lock) == seal
    assert archive.archive_shard(base, shard.name, dest, lease_path=lock) == seal
    with sqlite3.connect(base.with_name("journal_arrival_sequence.sqlite3")) as db:
        row = db.execute("SELECT shard_name,artifact_sha256,records,state FROM shared_replay_verified_archives").fetchall()
    assert row == [(shard.name, seal["sha256"], 5, "COPY_VERIFIED_SOURCE_RETAINED")]
    assert shard.is_file()


def test_inventory_audit_verifies_cross_day_and_detects_legacy_duplicate(tmp_path):
    base = tmp_path / "journal.sqlite3"
    journal = SharedIndexObservationJournal(str(base), spool_path=str(base) + ".spool")
    journal.start()
    try:
        now = time_ns()
        _ingest(journal, [_record(0, now), _record(1, now-86_400_000_000_000)])
        assert _wait(lambda: journal.recorder_snapshot()["sqlite_committed"] == 2)
    finally:
        journal.close()
    scratch = tmp_path / "audit"
    scratch.mkdir()
    lock = tmp_path / "owner.lock"
    result = archive.verify_inventory(base, scratch, lease_path=lock)
    assert result["global_sequence_unique"] and result["records"] == 2
    assert result["legacy_unproven_completeness"] == 2
    assert not result["roster_verified"] and len(result["shards"]) == 2
    assert not list(scratch.iterdir())
    for shard in tmp_path.glob("journal_????_??_??.sqlite3"):
        with sqlite3.connect(shard) as db:
            db.execute("UPDATE data_catalog SET sequence=1")
    with pytest.raises(archive.ArchiveIntegrityError, match="duplicate global"):
        archive.verify_inventory(base, scratch, lease_path=lock)
    assert not list(scratch.iterdir())


def test_inventory_audit_refuses_missing_registered_shard(tmp_path):
    base, shard, directory, lock = _fixture(tmp_path)
    result = archive.verify_inventory(base, directory, lease_path=lock)
    assert result["roster_verified"] and result["receipt_covered"] == 5
    shard.rename(shard.with_suffix(".removed"))
    with pytest.raises(archive.ArchiveIntegrityError, match="inventory"):
        archive.verify_inventory(base, directory, lease_path=lock)
