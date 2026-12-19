"""R1: bounded, read-only discovery of nested physical archive manifests.

Listing a manifest is discovery only. No archive is marked verified.
"""
from __future__ import annotations
from dataclasses import dataclass
from datetime import date
import json
import re
import subprocess
from typing import Callable

_DB = re.compile(r"shared_index_observations_(\d{4})_(\d{2})_(\d{2})\.sqlite3\Z")
_SNAPSHOT = re.compile(r"[a-f0-9]{32}\Z")
_REMOTE = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
_MAX_LIST_BYTES = 32 * 1024 * 1024
_MAX_ENTRIES = 250000


class ArchiveDiscoveryError(RuntimeError):
    pass


@dataclass(frozen=True)
class ArchiveCandidate:
    session: str
    archive_format: str
    database: str
    snapshot_id: str
    manifest_remote: str
    verified: bool = False


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ArchiveDiscoveryError("duplicate inventory key")
        result[key] = value
    return result


def _constant(_):
    raise ArchiveDiscoveryError("nonstandard JSON constant")


def parse_physical_inventory(payload: str, *, remote: str = "gdrive",
                             archive: str = "AlgoTrading-Historical") -> tuple[ArchiveCandidate, ...]:
    if not _REMOTE.fullmatch(remote) or not _REMOTE.fullmatch(archive):
        raise ValueError("invalid remote/archive")
    if not isinstance(payload, str) or len(payload.encode("utf-8")) > _MAX_LIST_BYTES:
        raise ArchiveDiscoveryError("inventory too large")
    try:
        entries = json.loads(payload, object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ArchiveDiscoveryError("invalid inventory JSON") from exc
    if not isinstance(entries, list) or len(entries) > _MAX_ENTRIES:
        raise ArchiveDiscoveryError("invalid inventory size")
    found = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise ArchiveDiscoveryError("invalid entry")
        path = entry.get("Path")
        if not isinstance(path, str):
            raise ArchiveDiscoveryError("missing entry path")
        if entry.get("IsDir") is True:
            continue
        bits = path.split("/")
        if len(bits) != 4 or bits[-1] != "manifest.json":
            continue
        kind, database, snapshot_id, _ = bits
        if kind not in ("physical-snapshots-v1", "physical-snapshots-v2"):
            continue
        m = _DB.fullmatch(database)
        if not m or not _SNAPSHOT.fullmatch(snapshot_id):
            raise ArchiveDiscoveryError("malformed physical archive path")
        try:
            session = date(*map(int, m.groups())).isoformat()
        except ValueError as exc:
            raise ArchiveDiscoveryError("invalid session date") from exc
        manifest = f"{remote}:{archive}/{path}"
        if manifest in found:
            raise ArchiveDiscoveryError("duplicate manifest")
        found[manifest] = ArchiveCandidate(session, kind, database, snapshot_id, manifest)
    return tuple(sorted(found.values(), key=lambda x: (x.session, x.archive_format, x.snapshot_id)))


def discover_physical_manifests(*, remote: str = "gdrive", archive: str = "AlgoTrading-Historical",
                                runner: Callable = subprocess.run, timeout_seconds: int = 120):
    if not _REMOTE.fullmatch(remote) or not _REMOTE.fullmatch(archive):
        raise ValueError("invalid remote/archive")
    if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 600:
        raise ValueError("invalid timeout")
    cmd = ["rclone", "lsjson", "--recursive", "--files-only",
           f"{remote}:{archive}/physical-snapshots-v1"]
    cmd2 = ["rclone", "lsjson", "--recursive", "--files-only",
            f"{remote}:{archive}/physical-snapshots-v2"]
    result = []
    for kind, command in (("physical-snapshots-v1", cmd), ("physical-snapshots-v2", cmd2)):
        try:
            proc = runner(command, capture_output=True, text=True, timeout=timeout_seconds, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ArchiveDiscoveryError("remote listing failed") from exc
        if proc.returncode != 0 or not isinstance(proc.stdout, str):
            raise ArchiveDiscoveryError("remote listing failed")
        if len(proc.stdout.encode("utf-8")) > _MAX_LIST_BYTES:
            raise ArchiveDiscoveryError("remote listing exceeds limit")
        try:
            entries = json.loads(proc.stdout, object_pairs_hook=_pairs, parse_constant=_constant)
        except (ValueError, TypeError, RecursionError) as exc:
            raise ArchiveDiscoveryError("malformed listing") from exc
        if not isinstance(entries, list) or len(entries) > _MAX_ENTRIES:
            raise ArchiveDiscoveryError("listing exceeds limit")
        prefixed = []
        for item in entries:
            if not isinstance(item, dict) or not isinstance(item.get("Path"), str):
                raise ArchiveDiscoveryError("malformed listing entry")
            prefixed.append({**item, "Path": kind + "/" + item["Path"]})
        result.extend(parse_physical_inventory(json.dumps(prefixed), remote=remote, archive=archive))
    return tuple(sorted(result, key=lambda x: (x.session, x.archive_format, x.snapshot_id)))
