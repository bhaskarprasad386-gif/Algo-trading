"""Fail-closed verification of an explicitly supplied physical snapshot receipt.

This module never deletes, uploads or changes SQLite. The receipt schema here
is an independent, strict readback contract; it is NOT assumed to match the
existing production snapshot manifest until migration is verified.
"""
import re
import hashlib
import json
from urllib.parse import unquote
from pathlib import Path

import importlib.util

_SPEC = importlib.util.spec_from_file_location("morning_remote_readback", Path(__file__).with_name("morning_remote_readback.py"))
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
readback_component = _MODULE.readback_component

PREFIX = "gdrive:AlgoTrading-Historical/physical-snapshots-v1/"
SUFFIXES = ("", "-wal", "-shm")
SHA = re.compile(r"[0-9a-f]{64}")

def verify_receipt(local_db: Path, receipt: dict, *, reader=readback_component):
    try:
        if not isinstance(receipt, dict) or receipt.get("schema") != "physical-readback-contract-v1":
            raise ValueError("UNKNOWN_RECEIPT_SCHEMA")
        if receipt.get("database") != local_db.name:
            raise ValueError("DATABASE_NAME_MISMATCH")
        compression = receipt.get("compression", "gz")
        if compression not in ("gz", "zst"):
            raise ValueError("UNSUPPORTED_COMPRESSION")
        prefix = PREFIX if compression == "gz" else "gdrive:AlgoTrading-Historical/physical-snapshots-v2/"
        components = receipt.get("components")
        if not isinstance(components, dict) or "" not in components or not set(components).issubset(SUFFIXES):
            raise ValueError("INVALID_COMPONENT_SET")
        source_components = receipt.get("source_components")
        if (not isinstance(source_components, list) or not source_components
                or len(source_components) != len(set(source_components))
                or "" not in source_components or not set(source_components).issubset(SUFFIXES)):
            raise ValueError("SOURCE_COMPONENT_INVENTORY_MISSING")
        if set(source_components) != set(components):
            raise ValueError("SOURCE_ARCHIVE_COMPONENT_MISMATCH")
        identity = receipt.get("snapshot_identity")
        if not isinstance(identity, dict):
            raise ValueError("SNAPSHOT_IDENTITY_MISSING")
        if identity.get("database") != local_db.name or identity.get("source_components") != source_components:
            raise ValueError("SNAPSHOT_IDENTITY_MISMATCH")
        for suffix, entry in components.items():
            if (not isinstance(entry, dict) or type(entry.get("bytes")) is not int
                    or entry["bytes"] <= 0 or not isinstance(entry.get("sha256"), str)
                    or SHA.fullmatch(entry["sha256"]) is None):
                raise ValueError("INVALID_COMPONENT_EVIDENCE")
        expected_fingerprint = identity.get("component_fingerprint")
        canonical = {suffix: {"bytes": components[suffix].get("bytes"),
                              "sha256": components[suffix].get("sha256")}
                     for suffix in sorted(components)}
        fingerprint = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if expected_fingerprint != fingerprint:
            raise ValueError("SNAPSHOT_COMPONENT_FINGERPRINT_MISMATCH")
        verified = {}
        archive_parent = None
        for suffix in SUFFIXES:
            if suffix not in components:
                continue
            entry = components[suffix]
            if not isinstance(entry, dict):
                raise ValueError("INVALID_COMPONENT_ENTRY")
            key, size, sha = entry.get("remote"), entry.get("bytes"), entry.get("sha256")
            if (not isinstance(key, str) or not key.startswith(prefix)
                    or "%" in key or any(part in (".", "..", "") for part in unquote(key[len(prefix):]).split("/"))
                    or any(ch in key for ch in ("\x00", "\n", "\r", "\\"))
                    or not key.endswith("/" + local_db.name + suffix + "." + compression)
                    or type(size) is not int or size <= 0 or not isinstance(sha, str)
                    or SHA.fullmatch(sha) is None):
                raise ValueError("INVALID_COMPONENT_EVIDENCE")
            parent = key.rsplit("/", 1)[0]
            if archive_parent is None:
                archive_parent = parent
            elif parent != archive_parent:
                raise ValueError("MIXED_ARCHIVE_SNAPSHOT_IDENTITY")
            try:
                outcome = reader(key, size, sha, compression=compression)
            except Exception:
                raise ValueError("REMOTE_COMPONENT_READBACK_EXCEPTION:" + (suffix or "main"))
            if outcome.get("ok") is not True or outcome.get("bytes") != size or outcome.get("sha256") != sha:
                raise ValueError("REMOTE_COMPONENT_READBACK_FAILED:" + (suffix or "main"))
            verified[suffix or "main"] = {"bytes": size, "sha256": sha}
        return {"ok": True, "verified": verified, "deletion_authorized": False}
    except (ValueError, TypeError, AttributeError) as exc:
        return {"ok": False, "reason": str(exc), "deletion_authorized": False}
