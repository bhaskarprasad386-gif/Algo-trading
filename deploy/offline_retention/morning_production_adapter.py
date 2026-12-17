"""Translate actual deploy/drive_snapshot.py physical manifest into readback receipt.

No deletion authority. Requires independent trusted source-component inventory;
the production manifest alone cannot prove what was present at capture time.
"""
import hashlib
import json
from pathlib import Path

def adapt_production_manifest(db: Path, manifest: dict, source_components: list):
    try:
        if not isinstance(manifest, dict) or manifest.get("database") != db.name:
            raise ValueError("DATABASE_NAME_MISMATCH")
        fmt = manifest.get("format")
        compression = manifest.get("compression")
        if not ((fmt == "sqlite-physical-v1" and compression in (None, "gzip"))
                or (fmt == "sqlite-physical-v2" and compression == "zstd")):
            raise ValueError("UNSUPPORTED_PHYSICAL_FORMAT")
        if manifest.get("source_quick_check") != "ok":
            raise ValueError("SOURCE_INTEGRITY_NOT_VERIFIED")
        files = manifest.get("files")
        if not isinstance(files, dict) or db.name not in files:
            raise ValueError("MAIN_COMPONENT_MISSING")
        if not isinstance(source_components, list) or not source_components or len(source_components) != len(set(source_components)):
            raise ValueError("SOURCE_INVENTORY_UNVERIFIED")
        components = {}
        remote_prefix = "gdrive:AlgoTrading-Historical/physical-snapshots-v2/" if fmt == "sqlite-physical-v2" else "gdrive:AlgoTrading-Historical/physical-snapshots-v1/"
        ext = ".zst" if fmt == "sqlite-physical-v2" else ".gz"
        remote_parent = None
        for name, record in files.items():
            suffix = name[len(db.name):] if name.startswith(db.name) else None
            if suffix not in ("", "-wal", "-shm") or not isinstance(record, dict):
                raise ValueError("UNKNOWN_COMPONENT")
            key, size, sha = record.get("remote"), record.get("bytes"), record.get("sha256")
            if (not isinstance(key, str) or not key.startswith(remote_prefix)
                    or not key.endswith("/" + name + ext) or type(size) is not int or size <= 0
                    or not isinstance(sha, str) or len(sha) != 64
                    or any(ch not in "0123456789abcdef" for ch in sha)):
                raise ValueError("INVALID_PRODUCTION_COMPONENT")
            parent = key.rsplit("/", 1)[0]
            if remote_parent is None:
                remote_parent = parent
            elif remote_parent != parent:
                raise ValueError("MIXED_PRODUCTION_SNAPSHOT")
            components[suffix] = dict(remote=key, bytes=size, sha256=sha)
        if set(components) != set(source_components):
            raise ValueError("SOURCE_ARCHIVE_COMPONENT_MISMATCH")
        canonical = {suffix: {"bytes": components[suffix]["bytes"], "sha256": components[suffix]["sha256"]}
                     for suffix in sorted(components)}
        fingerprint = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return {"ok": True, "receipt": {"schema": "physical-readback-contract-v1", "database": db.name, "compression": "zst" if fmt == "sqlite-physical-v2" else "gz",
                 "source_components": source_components, "components": components,
                 "snapshot_identity": {"database": db.name, "source_components": source_components,
                                       "component_fingerprint": fingerprint}},
                "deletion_authorized": False}
    except (TypeError, ValueError, AttributeError) as exc:
        return {"ok": False, "reason": str(exc), "deletion_authorized": False}
