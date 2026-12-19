"""Read-only discovery of local and Google Drive replay session inventory.

Inventory is *unverified* until each session has passed the existing
manifest and SHA256 verification. Never label a remote listing as verified.
"""
from __future__ import annotations

from datetime import date
import json
from pathlib import Path
import re
import subprocess
from typing import Callable

from .historical_timeline import SessionSource

_SESSION = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_REMOTE = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")


class InventoryDiscoveryError(RuntimeError):
    pass


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """Reject ambiguous duplicate keys in the remote inventory response."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise InventoryDiscoveryError("duplicate key in remote inventory")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> None:
    raise InventoryDiscoveryError("non-standard constant in remote inventory")


def _session(name: str) -> bool:
    if not isinstance(name, str) or not _SESSION.fullmatch(name):
        return False
    try:
        return date.fromisoformat(name).isoformat() == name
    except ValueError:
        return False


def discover_local_sessions(root: str | Path) -> tuple[SessionSource, ...]:
    """Discover directory names only; caller verifies archive bytes later."""
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise InventoryDiscoveryError("local archive root unavailable or unsafe")
    result = []
    for entry in root.iterdir():
        if _session(entry.name) and not entry.is_symlink() and entry.is_dir():
            result.append(SessionSource(entry.name, "local", False, False))
    return tuple(sorted(result, key=lambda item: item.session))


def discover_drive_sessions(*, remote: str = "gdrive",
                            archive: str = "AlgoTrading-Historical",
                            runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
                            timeout_seconds: int = 30) -> tuple[SessionSource, ...]:
    """List remote directories without downloading or altering any data."""
    if not _REMOTE.fullmatch(remote) or not _REMOTE.fullmatch(archive):
        raise ValueError("invalid remote or archive")
    if type(timeout_seconds) is not int or timeout_seconds < 1:
        raise ValueError("invalid timeout")
    cmd = ["rclone", "lsjson", "--dirs-only", "--max-depth", "1",
           f"{remote}:{archive}"]
    try:
        completed = runner(cmd, capture_output=True, text=True, check=False,
                           timeout=timeout_seconds)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise InventoryDiscoveryError("remote inventory unavailable") from exc
    stdout = getattr(completed, "stdout", None)
    if (completed.returncode != 0 or not isinstance(stdout, str)
            or len(stdout) > 4 * 1024 * 1024):
        raise InventoryDiscoveryError("remote inventory failed or too large")
    try:
        entries = json.loads(
            stdout,
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant,
        )
    except InventoryDiscoveryError:
        raise
    except (ValueError, TypeError, RecursionError) as exc:
        raise InventoryDiscoveryError("malformed remote inventory") from exc
    if not isinstance(entries, list) or len(entries) > 100000:
        raise InventoryDiscoveryError("invalid remote inventory")
    names = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise InventoryDiscoveryError("invalid inventory entry")
        name = entry.get("Name")
        if _session(name):
            if entry.get("IsDir") is not True:
                raise InventoryDiscoveryError("date-shaped inventory entry is not a directory")
            if name in names:
                raise InventoryDiscoveryError("duplicate session in remote inventory")
            names.add(name)
    return tuple(SessionSource(name, "drive", False, False) for name in sorted(names))
