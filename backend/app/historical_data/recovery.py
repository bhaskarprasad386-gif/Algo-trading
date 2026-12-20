"""Rebuild private receipt state from independently pinned Parquet bytes."""
import hashlib
from pathlib import Path
import tempfile
import time

from app.backtesting.drive_parquet import (
    _commit_receipt, _receipt, _remote, _transfer, publication_lock, BLOCK,
)
from app.backtesting.drive_stream_verify import VerificationError
from .archive_registry import metadata


def restore(state, *, session, manifest_sha256, sha256, guard):
    remote = _remote(dict(session=session, manifest_sha256=manifest_sha256,
                          sha256=sha256, bytes=1, records=1))
    marker = remote.removesuffix(".parquet") + ".manifest.json"
    data = metadata(["rclone", "cat", marker, "--count", "1048577"], guard, 1 << 20)
    with tempfile.TemporaryDirectory(dir=state) as tmp:
        folder = Path(tmp) / "parquet-receipts-v1" / session
        folder.mkdir(parents=True)
        (folder / (sha256 + ".json")).write_bytes(data)
        r = _receipt(tmp, session, sha256)
    if r["remote"] != remote or r["replay_qualified"] is not False:
        raise VerificationError("invalid recovery identity")
    digest = hashlib.sha256()
    blocks, pending = [], bytearray()
    size = 0

    def read(chunk):
        nonlocal size
        size += len(chunk)
        if size > r["bytes"]:
            raise VerificationError("oversized partition")
        digest.update(chunk)
        pending.extend(chunk)
        while len(pending) >= BLOCK:
            blocks.append(hashlib.sha256(pending[:BLOCK]).hexdigest())
            del pending[:BLOCK]

    _transfer(["rclone", "cat", remote], guard, time.monotonic()+3600, read)
    if pending:
        blocks.append(hashlib.sha256(pending).hexdigest())
    if size != r["bytes"] or digest.hexdigest() != sha256 or blocks != r["blocks"]:
        raise VerificationError("recovery checksum mismatch")
    # Coverage claims are regenerated from observations after restore.
    r.pop("core_minutes", None)
    with publication_lock(state):
        target = Path(state) / "parquet-receipts-v1" / session / (sha256+".json")
        if target.exists():
            old = _receipt(state, session, sha256)
            if any(old.get(k) != v for k, v in r.items()):
                raise VerificationError("conflicting local evidence")
            return old
        return _commit_receipt(state, r, guard)
