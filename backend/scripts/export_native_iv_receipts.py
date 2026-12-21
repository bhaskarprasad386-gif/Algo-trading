"""Read-only, bounded export of already persisted native Angel One IV receipts.

This does not call a broker, pair REST values to WS ticks, or enable signals.
The source is a private NativeIVCaptureStore directory. Output is a single
atomic JSONL.gz with an independent SHA256 sidecar for off-VPS archiving.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime
from hashlib import sha256
import gzip
import json
import os
from pathlib import Path
import re
import stat
import tempfile
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
MAX_RECEIPTS = 100_000
MAX_RECEIPT_BYTES = 64 * 1024
HEX = re.compile(r"[0-9a-f]{64}\.json\Z")
SCOPES = {"NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"}


def export_receipts(source: Path, destination: Path, day: date):
    source = source.resolve(strict=True)
    if not source.is_dir() or source.is_symlink():
        raise ValueError("private capture directory required")
    destination = destination.absolute()
    sidecar = destination.with_name(destination.name + ".sha256")
    if destination.exists() or destination.is_symlink() or sidecar.exists() or sidecar.is_symlink():
        raise FileExistsError("refuse overwrite of historical evidence")
    if destination.parent.resolve() == source:
        raise ValueError("output must not be inside receipt directory")
    names = []
    for path in source.iterdir():
        if HEX.fullmatch(path.name):
            names.append(path.name)
            if len(names) > MAX_RECEIPTS:
                raise ValueError("receipt directory exceeds bounded export limit")
    names.sort()
    count = 0
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".native-iv-", delete=False) as f:
            tmp = Path(f.name)
            with gzip.GzipFile(filename="", fileobj=f, mode="wb", mtime=0) as z:
                for name in names:
                    path = source / name
                    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                    with os.fdopen(fd, "rb") as handle:
                        info = os.fstat(handle.fileno())
                        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_RECEIPT_BYTES:
                            raise ValueError("invalid receipt size/type")
                        raw = handle.read(MAX_RECEIPT_BYTES + 1)
                    digest = path.stem
                    if sha256(raw).hexdigest() != digest:
                        raise ValueError("receipt SHA256 mismatch")
                    obj = json.loads(raw)
                    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":"),
                                           ensure_ascii=True, allow_nan=False).encode("ascii")
                    if raw != canonical:
                        raise ValueError("noncanonical native IV receipt")
                    stamp = obj.get("captured_at_ns")
                    if (obj.get("version") != 1 or
                        obj.get("scope") != "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING" or
                        obj.get("source") != "ANGEL_ONE_OPTION_GREEKS" or
                        obj.get("clock") != "LOCAL_RESPONSE_CAPTURE" or
                        obj.get("iv_unit") != "DECIMAL" or
                        obj.get("stream") not in SCOPES or
                        type(stamp) is not int or stamp <= 0 or
                        not isinstance(obj.get("values"), list) or
                        len(obj["values"]) > 26):
                        raise ValueError("invalid native IV provenance")
                    if datetime.fromtimestamp(stamp // 1_000_000_000, IST).date() != day:
                        continue
                    count += 1
                    z.write(json.dumps({"receipt_sha256": digest, "capture": obj},
                                       sort_keys=True, separators=(",", ":"),
                                       allow_nan=False).encode("ascii") + b"\n")
            f.flush()
            os.fsync(f.fileno())
        compressed_size = tmp.stat().st_size
        with tmp.open("rb") as compressed:
            digest = sha256()
            while chunk := compressed.read(1024 * 1024):
                digest.update(chunk)
            digest = digest.hexdigest()
        os.link(tmp, destination)  # never overwrite a previous export
        with sidecar.open("x", encoding="ascii") as f:
            f.write(digest + "  " + destination.name + "\n")
            f.flush()
            os.fsync(f.fileno())
        dirfd = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
        return {"date": day.isoformat(), "receipts": count,
                "sha256": digest, "bytes": compressed_size,
                "status": "EXPORTED_REST_CAPTURES_NOT_WS_PAIRING"}
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--capture-dir", type=Path, required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(export_receipts(args.capture_dir, args.output, args.date),
                     sort_keys=True))


if __name__ == "__main__":
    main()

