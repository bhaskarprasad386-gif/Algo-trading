"""Bounded offline JSONL reader for universal scanner replay.

This is an explicit interchange format, not a claim that existing journal
archives already use it. Only a SHA256-verified cache file may be supplied.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Iterator

from .scanner_registry import ReplayEvent


class ReplayFormatError(ValueError):
    pass


def read_replay_events(path: str | Path, *, max_events: int = 2_000_000,
                       max_line_bytes: int = 1 << 20) -> Iterator[ReplayEvent]:
    if type(max_events) is not int or max_events < 1:
        raise ValueError("invalid event limit")
    if type(max_line_bytes) is not int or not 64 <= max_line_bytes <= (8 << 20):
        raise ValueError("invalid line limit")
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise ReplayFormatError("unsafe or missing replay file")
    previous = None
    with path.open("rb") as stream:
        for index, line in enumerate(stream, 1):
            if index > max_events:
                raise ReplayFormatError("event limit exceeded")
            if len(line) > max_line_bytes:
                raise ReplayFormatError(f"line {index} exceeds limit")
            try:
                raw = json.loads(line)
            except (UnicodeError, ValueError) as exc:
                raise ReplayFormatError(f"invalid JSON line {index}") from exc
            if not isinstance(raw, dict) or set(raw) != {
                "session", "timestamp_ns", "instrument", "payload"
            }:
                raise ReplayFormatError(f"invalid event schema at line {index}")
            session = raw["session"]
            from datetime import date
            try:
                if not isinstance(session, str) or date.fromisoformat(session).isoformat() != session:
                    raise ValueError()
            except ValueError as exc:
                raise ReplayFormatError(f"invalid session at line {index}") from exc
            timestamp = raw["timestamp_ns"]
            if type(timestamp) is not int or timestamp < 0:
                raise ReplayFormatError(f"invalid timestamp at line {index}")
            if raw["instrument"] not in {"NIFTY", "BANKNIFTY"}:
                raise ReplayFormatError(f"invalid instrument at line {index}")
            if not isinstance(raw["payload"], dict):
                raise ReplayFormatError(f"invalid payload at line {index}")
            key = (session, timestamp)
            if previous is not None and key < previous:
                raise ReplayFormatError(f"out-of-order event at line {index}")
            previous = key
            yield ReplayEvent(session, timestamp, raw["instrument"], raw["payload"])
