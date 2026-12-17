"""Read-only Google Drive physical snapshot manifest validation.

This verifies manifest and local file identity, not a remote restore. It never
authorizes deletion. A separate restore must compare every archived component.
"""
import hashlib
import json
from pathlib import Path

def verify_manifest(local_db: Path, manifest: dict):
    try:
        if manifest.get("database") != local_db.name:
            raise ValueError("DATABASE_NAME_MISMATCH")
        if manifest.get("format") not in ("sqlite-physical-v1", "sqlite-physical-v2"):
            raise ValueError("UNKNOWN_ARCHIVE_FORMAT")
        if manifest.get("source_quick_check") != "ok":
            raise ValueError("SOURCE_CHECK_MISSING")
        components = manifest.get("files")
        if not isinstance(components, dict) or "" not in components:
            raise ValueError("MAIN_COMPONENT_MISSING")
        for suffix, record in components.items():
            if suffix not in ("", "-wal", "-shm"):
                raise ValueError("UNKNOWN_COMPONENT")
            if not isinstance(record, dict):
                raise ValueError("INVALID_COMPONENT")
        return {"ok": True, "components": sorted(components)}
    except (TypeError, ValueError) as exc:
        return {"ok": False, "reason": str(exc)}

def local_sha256(path: Path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()
