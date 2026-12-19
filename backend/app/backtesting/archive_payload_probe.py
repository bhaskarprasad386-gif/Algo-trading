"""Bounded, read-only archive payload identification for detached replay.

Format identification is advisory, never proof of archive integrity or scanner
compatibility. Callers must verify manifest, SHA256 and explicit source type.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import json
import os
import stat

MAX_SAMPLE = 1 << 20  # matches the default ReplayEvent JSONL line limit
SQLITE_MAGIC = b"SQLite format 3\x00"


@dataclass(frozen=True)
class PayloadProbe:
    kind: str
    evidence: str
    verified: bool = False


class PayloadProbeError(ValueError):
    pass


def probe_payload(path: str | Path, *, sample_bytes: int = MAX_SAMPLE) -> PayloadProbe:
    """Inspect an immutable regular file with no network, DB or broker access.

    A probe must not route data automatically: JSONL schemas may overlap.
    """
    if type(sample_bytes) is not int or not 64 <= sample_bytes <= MAX_SAMPLE:
        raise ValueError("invalid probe sample size")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise PayloadProbeError("cannot safely open payload") from exc
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise PayloadProbeError("payload must be a regular file")
        sample = os.read(fd, sample_bytes)
        after = os.fstat(fd)
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns,
                before.st_ctime_ns) != (after.st_dev, after.st_ino,
                after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise PayloadProbeError("payload changed during probe")
    finally:
        os.close(fd)

    if sample.startswith(b"SQLite format 3\x00"):
        return PayloadProbe("sqlite", "SQLite header only; schema not validated")
    if not sample:
        return PayloadProbe("unknown", "empty payload")
    try:
        lines = sample.splitlines(keepends=True)
        first = next((line for line in lines if line.strip()), None)
        if first is None:
            return PayloadProbe("unknown", "whitespace-only payload")
        # Never parse a truncated first JSONL record as if it were complete.
        # The reader permits lines up to 1 MiB; the probe samples that much.
        if not first.endswith((b"\\n", b"\\r")) and before.st_size > len(sample):
            return PayloadProbe("unknown", "first JSONL record exceeds probe sample")
        record = json.loads(first)
    except (UnicodeDecodeError, ValueError):
        return PayloadProbe("unknown", "no recognized header or JSON record")
    if isinstance(record, dict):
        return PayloadProbe("jsonl_candidate", "JSON object first line; schema not validated")
    return PayloadProbe("unknown", "JSON first line is not an object")


def require_declared_source(probe: PayloadProbe, declared: str) -> None:
    """Fail closed on mismatched container format; never infer scanner identity."""
    if declared not in {"vptx_accepted_mailbox", "positioning_sqlite_journal",
                        "early_impulse_sqlite_journal", "normalized_replay_jsonl"}:
        raise PayloadProbeError("unsupported explicit source type")
    expected = ("jsonl_candidate" if declared in {"vptx_accepted_mailbox", "normalized_replay_jsonl"}
                else "sqlite")
    if probe.kind != expected:
        raise PayloadProbeError("declared source does not match payload container")
