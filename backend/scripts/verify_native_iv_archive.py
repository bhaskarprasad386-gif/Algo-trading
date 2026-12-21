"""Offline verification of a historical native-IV JSONL.gz archive.

Verify SHA256 of the compressed archive, every receipt's content digest,
source provenance, date partition and duplicate receipt identity.
No broker/network access, no live database, no signals.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime
import gzip
from hashlib import sha256
import json
from pathlib import Path
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
MAX_ARCHIVE_BYTES = 256 * 1024 * 1024
MAX_RECEIPTS = 100_000
MAX_LINE_BYTES = 128 * 1024


def verify_archive(archive: Path, day: date):
    archive = archive.absolute()
    sidecar = archive.with_name(archive.name + ".sha256")
    if archive.is_symlink() or sidecar.is_symlink():
        raise ValueError("symlink archive/sidecar refused")
    if not archive.is_file() or not sidecar.is_file():
        raise ValueError("archive and SHA256 sidecar required")
    if archive.stat().st_size > MAX_ARCHIVE_BYTES:
        raise ValueError("archive exceeds verification bound")
    expected_line = sidecar.read_text(encoding="ascii").strip()
    parts = expected_line.split("  ")
    if len(parts) != 2 or parts[1] != archive.name or len(parts[0]) != 64:
        raise ValueError("invalid SHA256 sidecar")
    digest = sha256()
    with archive.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            digest.update(chunk)
    if digest.hexdigest() != parts[0]:
        raise ValueError("archive SHA256 mismatch")
    count = 0
    seen = set()
    by_stream = {}
    with gzip.open(archive, "rb") as stream:
        while line := stream.readline(MAX_LINE_BYTES + 1):
            count += 1
            if count > MAX_RECEIPTS or len(line) > MAX_LINE_BYTES:
                raise ValueError("archive row bound exceeded")
            row = json.loads(line)
            capture = row["capture"]
            receipt_digest = row["receipt_sha256"]
            canonical = json.dumps(capture, sort_keys=True, separators=(",", ":"),
                                   ensure_ascii=True, allow_nan=False).encode("ascii")
            if receipt_digest != sha256(canonical).hexdigest():
                raise ValueError("receipt SHA256 mismatch")
            if receipt_digest in seen:
                raise ValueError("duplicate receipt")
            seen.add(receipt_digest)
            if (capture.get("version") != 1 or
                capture.get("scope") != "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING" or
                capture.get("source") != "ANGEL_ONE_OPTION_GREEKS" or
                capture.get("clock") != "LOCAL_RESPONSE_CAPTURE" or
                capture.get("iv_unit") != "DECIMAL" or
                capture.get("stream") not in ("NIFTY_WEEKLY", "BANKNIFTY_MONTHLY") or
                type(capture.get("captured_at_ns")) is not int or
                not isinstance(capture.get("values"), list) or
                len(capture["values"]) > (26 if capture["stream"] == "NIFTY_WEEKLY" else 22)):
                raise ValueError("invalid capture provenance")
            actual_day = datetime.fromtimestamp(
                capture["captured_at_ns"] // 1_000_000_000, IST).date()
            if actual_day != day:
                raise ValueError("capture date partition mismatch")
            name = capture["stream"]
            by_stream[name] = by_stream.get(name, 0) + 1
    return {"date": day.isoformat(), "receipts": count,
            "by_stream": by_stream, "archive_sha256": digest.hexdigest(),
            "status": "VERIFIED_REST_CAPTURES_NOT_WS_PAIRING"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    print(json.dumps(verify_archive(args.archive, args.date), sort_keys=True))


if __name__ == "__main__":
    main()

