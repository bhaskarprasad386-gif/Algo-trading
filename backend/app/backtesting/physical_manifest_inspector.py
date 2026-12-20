"""R1 read-only manifest inspection, bounded by bytes and candidate count.

A successful inspection validates declared metadata ONLY, never archive payload integrity.
"""
from __future__ import annotations
from dataclasses import dataclass
import hashlib
import subprocess
from typing import Callable, Iterable

from .physical_archive_inventory import ArchiveCandidate
from .physical_archive_adapter import parse_physical_snapshot, PhysicalArchiveError

MAX_MANIFEST_BYTES = 1024 * 1024


class ManifestInspectionError(RuntimeError):
    pass


@dataclass(frozen=True)
class InspectedManifest:
    session: str
    manifest_remote: str
    manifest_sha256: str
    archive_format: str
    declared_records: int
    declared_bytes: int
    component_count: int
    metadata_valid: bool = True
    payload_sha256_verified: bool = False
    session_coverage_verified: bool = False


def inspect_manifest(candidate: ArchiveCandidate, *, reader: Callable[[str], bytes]) -> InspectedManifest:
    if not isinstance(candidate, ArchiveCandidate) or candidate.verified is not False:
        raise ManifestInspectionError("unverified discovery candidate required")
    try:
        payload = reader(candidate.manifest_remote)
    except Exception as exc:
        raise ManifestInspectionError("manifest read failed") from exc
    if not isinstance(payload, bytes) or not 0 < len(payload) <= MAX_MANIFEST_BYTES:
        raise ManifestInspectionError("manifest too large or invalid")
    try:
        parsed = parse_physical_snapshot(payload, manifest_remote=candidate.manifest_remote)
    except (PhysicalArchiveError, ValueError) as exc:
        raise ManifestInspectionError("manifest validation failed") from exc
    if (parsed.session != candidate.session or parsed.database != candidate.database
            or parsed.format != candidate.archive_format.replace("physical-snapshots", "sqlite-physical")):
        raise ManifestInspectionError("manifest disagrees with inventory")
    return InspectedManifest(
        session=parsed.session, manifest_remote=candidate.manifest_remote,
        manifest_sha256=hashlib.sha256(payload).hexdigest(),
        archive_format=parsed.format, declared_records=parsed.records,
        declared_bytes=sum(x.uncompressed_bytes for x in parsed.components),
        component_count=len(parsed.components),
    )


def inspect_candidates(candidates: Iterable[ArchiveCandidate], *, reader: Callable[[str], bytes],
                       max_candidates: int = 1000) -> tuple[InspectedManifest, ...]:
    if type(max_candidates) is not int or not 1 <= max_candidates <= 10000:
        raise ValueError("invalid candidate limit")
    result = []
    seen = set()
    for candidate in candidates:
        if len(result) >= max_candidates:
            raise ManifestInspectionError("candidate limit exceeded")
        if candidate.manifest_remote in seen:
            raise ManifestInspectionError("duplicate candidate")
        seen.add(candidate.manifest_remote)
        result.append(inspect_manifest(candidate, reader=reader))
    return tuple(result)


def rclone_manifest_reader(*, config_path: str | None = None, timeout_seconds: int = 60,
                           runner: Callable = subprocess.run) -> Callable[[str], bytes]:
    """Read ONLY the small manifest. No database/WAL downloads."""
    if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 600:
        raise ValueError("invalid timeout")
    def read(remote: str) -> bytes:
        if not isinstance(remote, str) or not remote.startswith("gdrive:AlgoTrading-Historical/physical-snapshots-") or not remote.endswith("/manifest.json"):
            raise ManifestInspectionError("untrusted manifest remote")
        cmd = ["rclone"]
        if config_path is not None:
            cmd += ["--config", config_path]
        cmd += ["cat", remote]
        try:
            proc = runner(cmd, capture_output=True, timeout=timeout_seconds, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ManifestInspectionError("manifest fetch failed") from exc
        if proc.returncode != 0 or not isinstance(proc.stdout, bytes) or len(proc.stdout) > MAX_MANIFEST_BYTES:
            raise ManifestInspectionError("manifest fetch invalid")
        return proc.stdout
    return read
