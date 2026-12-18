"""Crash-safe replay progress checkpoints, independent of live scanners.

A checkpoint is a replay cursor, not a proof of processed side effects.
Consumers must commit output atomically/idempotently before advancing it.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import tempfile

_SHA = re.compile(r"[0-9a-f]{64}\Z")
_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


class CheckpointError(ValueError):
    pass


@dataclass(frozen=True)
class ReplayCursor:
    run_id: str
    dataset_sha256: str
    strategy_sha256: str
    next_event: int
    output_commit: str


def _validate(cursor: ReplayCursor) -> None:
    if not isinstance(cursor.run_id, str) or not _KEY.fullmatch(cursor.run_id):
        raise CheckpointError("invalid run ID")
    if not isinstance(cursor.dataset_sha256, str) or not _SHA.fullmatch(cursor.dataset_sha256):
        raise CheckpointError("invalid dataset fingerprint")
    if not isinstance(cursor.strategy_sha256, str) or not _SHA.fullmatch(cursor.strategy_sha256):
        raise CheckpointError("invalid strategy fingerprint")
    if type(cursor.next_event) is not int or cursor.next_event < 0:
        raise CheckpointError("invalid replay offset")
    if not isinstance(cursor.output_commit, str) or not _SHA.fullmatch(cursor.output_commit):
        raise CheckpointError("invalid output commit fingerprint")


class ReplayCheckpointStore:
    """One writer per run_id; caller must enforce run-level exclusive locking."""

    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _path(self, run_id: str) -> Path:
        if not isinstance(run_id, str) or not _KEY.fullmatch(run_id):
            raise CheckpointError("invalid run ID")
        return self.root / (run_id + ".json")

    def load(self, run_id: str, *, dataset_sha256: str,
             strategy_sha256: str) -> ReplayCursor | None:
        path = self._path(run_id)
        if path.is_symlink():
            raise CheckpointError("symlinked checkpoint")
        try:
            with path.open("rb") as handle:
                data = handle.read(4097)
        except FileNotFoundError:
            return None
        if len(data) > 4096:
            raise CheckpointError("checkpoint too large")
        try:
            raw = json.loads(data)
            if not isinstance(raw, dict) or set(raw) != {
                "version", "run_id", "dataset_sha256", "strategy_sha256",
                "next_event", "output_commit"
            } or type(raw["version"]) is not int or raw["version"] != 1:
                raise ValueError("invalid checkpoint schema")
            cursor = ReplayCursor(**{k: raw[k] for k in (
                "run_id", "dataset_sha256", "strategy_sha256",
                "next_event", "output_commit")})
            _validate(cursor)
        except (ValueError, TypeError, KeyError) as exc:
            raise CheckpointError("corrupt checkpoint") from exc
        if cursor.run_id != run_id:
            raise CheckpointError("checkpoint run mismatch")
        if cursor.dataset_sha256 != dataset_sha256 or cursor.strategy_sha256 != strategy_sha256:
            raise CheckpointError("dataset or strategy changed; resume prohibited")
        return cursor

    def save(self, cursor: ReplayCursor) -> None:
        _validate(cursor)
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.root.is_symlink():
            raise CheckpointError("symlinked checkpoint root")
        path = self._path(cursor.run_id)
        if path.is_symlink():
            raise CheckpointError("symlinked checkpoint")
        previous = self.load(cursor.run_id, dataset_sha256=cursor.dataset_sha256,
                             strategy_sha256=cursor.strategy_sha256)
        if previous is not None and cursor.next_event < previous.next_event:
            raise CheckpointError("replay cursor cannot move backwards")
        payload = json.dumps({"version": 1, **vars(cursor)}, sort_keys=True).encode()
        name = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.root, prefix=".checkpoint-",
                                             delete=False) as stream:
                name = stream.name
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, path)
            name = None
            fd = os.open(self.root, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            if name is not None:
                os.unlink(name)
