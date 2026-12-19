"""Explicit metadata-only refresh. Use a dedicated, private research directory."""
from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date
from functools import partial
import os
from pathlib import Path
import selectors
import subprocess
import time

from .durable_archive_catalog import CatalogStoreError, publish_catalog, query_catalog
from .physical_archive_inventory import discover_physical_manifests, _MAX_LIST_BYTES
from .physical_manifest_inspector import (
    MAX_MANIFEST_BYTES, ManifestInspectionError, inspect_candidates, rclone_manifest_reader,
)


class RefreshDeferred(RuntimeError):
    pass


def _idle(guard):
    if guard() is not True:
        raise RefreshDeferred("backup idle status required")


def _run(cmd, *, guard, timeout, text=False, **kwargs):
    """Bound stdout during transfer and stop only our child on guard changes."""
    _idle(guard)
    listing = cmd[1] == "lsjson"
    cap = _MAX_LIST_BYTES if listing else MAX_MANIFEST_BYTES
    if listing:
        cmd = [*cmd, "--include", "manifest.json"]
    else:
        cmd = [*cmd, "--count", str(cap + 1)]
    deadline = time.monotonic() + timeout
    data = bytearray()
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          stdin=subprocess.DEVNULL) as proc:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                while True:
                    _idle(guard)
                    left = deadline - time.monotonic()
                    if left <= 0:
                        raise subprocess.TimeoutExpired(cmd, timeout)
                    if not selector.select(min(left, 0.5)):
                        continue
                    chunk = os.read(proc.stdout.fileno(), min(65536, cap + 1 - len(data)))
                    if not chunk:
                        break
                    data.extend(chunk)
                    if len(data) > cap:
                        raise CatalogStoreError("Drive metadata exceeds byte budget")
            status = proc.wait(timeout=max(0, deadline - time.monotonic()))
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    return subprocess.CompletedProcess(cmd, status, data.decode() if text else bytes(data))


def refresh_drive_catalog(state_dir: str | Path, *, guard: Callable[[], bool],
                          max_candidates: int = 5000):
    """List both versions and commit only a complete, consistent inspection."""
    if type(max_candidates) is not int or not 1 <= max_candidates <= 10000:
        raise ValueError("invalid candidate limit")
    runner = partial(_run, guard=guard)
    candidates = discover_physical_manifests(runner=runner)
    if not candidates or len(candidates) > max_candidates:
        raise CatalogStoreError("empty or over-budget inventory")
    try:
        checked = inspect_candidates(candidates, reader=rclone_manifest_reader(runner=runner),
                                     max_candidates=max_candidates)
    except ManifestInspectionError as exc:
        if isinstance(exc.__cause__, RefreshDeferred):
            raise exc.__cause__ from None
        raise
    _idle(guard)
    return publish_catalog(Path(state_dir) / "drive-inventory.sqlite3", candidates, checked,
                           require_continuity=True, guard=guard)


def lookup_drive_sessions(state_dir: str | Path, *, sessions: Sequence[str]) -> dict:
    """Offline lookup for caller-specified dates, retaining every snapshot."""
    if isinstance(sessions, str) or not 1 <= len(sessions) <= 366:
        raise ValueError("expected 1 to 366 explicit dates")
    dates = sorted(set(sessions))
    if any(date.fromisoformat(d).isoformat() != d for d in dates):
        raise ValueError("expected ISO dates")
    result = query_catalog(Path(state_dir) / "drive-inventory.sqlite3",
                           start=dates[0], end=dates[-1], limit=10000)
    if result["truncated"]:
        raise CatalogStoreError("incomplete catalog query")
    grouped = {d: [] for d in dates}
    for row in result["records"]:
        if row["session"] in grouped:
            grouped[row["session"]].append(row)
    return {"generation": result["generation"], "sessions": grouped,
            "missing": [d for d in dates if not grouped[d]],
            "multiple": [d for d in dates if len(grouped[d]) > 1],
            "archive_bytes_verified": False, "trading_calendar_validated": False}
