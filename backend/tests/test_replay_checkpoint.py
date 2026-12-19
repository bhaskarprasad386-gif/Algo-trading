"""Checkpoint safety and restart regression tests."""
from dataclasses import replace
import pytest

from app.backtesting.replay_checkpoint import (
    CheckpointError, ReplayCheckpointStore, ReplayCursor,
)

A = "a" * 64
B = "b" * 64
C = "c" * 64


def cursor(next_event=0):
    return ReplayCursor("run-16dec", A, B, next_event, C)


def test_restart_recovers_exact_offset(tmp_path):
    first = ReplayCheckpointStore(tmp_path)
    first.save(cursor(100))
    second = ReplayCheckpointStore(tmp_path)
    assert second.load("run-16dec", dataset_sha256=A, strategy_sha256=B) == cursor(100)


def test_dataset_change_blocks_resume(tmp_path):
    store = ReplayCheckpointStore(tmp_path)
    store.save(cursor(10))
    with pytest.raises(CheckpointError, match="changed"):
        store.load("run-16dec", dataset_sha256=C, strategy_sha256=B)


def test_strategy_change_blocks_resume(tmp_path):
    store = ReplayCheckpointStore(tmp_path)
    store.save(cursor(10))
    with pytest.raises(CheckpointError, match="changed"):
        store.load("run-16dec", dataset_sha256=A, strategy_sha256=C)


def test_regression_rejected(tmp_path):
    store = ReplayCheckpointStore(tmp_path)
    store.save(cursor(100))
    with pytest.raises(CheckpointError, match="backwards"):
        store.save(cursor(99))


def test_corruption_rejected(tmp_path):
    store = ReplayCheckpointStore(tmp_path)
    store.save(cursor(10))
    (tmp_path / "run-16dec.json").write_text("{broken")
    with pytest.raises(CheckpointError, match="corrupt"):
        store.load("run-16dec", dataset_sha256=A, strategy_sha256=B)


def test_symlink_checkpoint_rejected(tmp_path):
    (tmp_path / "outside").write_text("{}")
    (tmp_path / "run-16dec.json").symlink_to(tmp_path / "outside")
    with pytest.raises(CheckpointError, match="symlink"):
        ReplayCheckpointStore(tmp_path).load("run-16dec", dataset_sha256=A, strategy_sha256=B)


def test_invalid_run_id_rejected(tmp_path):
    with pytest.raises(CheckpointError):
        ReplayCheckpointStore(tmp_path).save(replace(cursor(), run_id="../escape"))


def test_bool_offset_rejected(tmp_path):
    with pytest.raises(CheckpointError):
        ReplayCheckpointStore(tmp_path).save(replace(cursor(), next_event=True))
