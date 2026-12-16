"""Bounded lossless gzip staging for immutable archive artifacts.

Standalone qualification boundary; no live journal access or source deletion.
"""
import gzip
import hashlib
import os
from pathlib import Path
import shutil
import tempfile
from .drive_archive_transfer import _guard

CHUNK = 1024 * 1024
RESERVE = 128 * CHUNK

def transform(source, destination, *, expected_sha256, expected_size, max_output_bytes, decompress=False):
    _guard()
    src, dst = Path(source), Path(destination)
    if src.is_symlink() or not src.is_file():
        raise ValueError("source must be a regular artifact")
    if dst.exists() or dst.is_symlink():
        raise FileExistsError(dst)
    if type(max_output_bytes) is not int or max_output_bytes <= 0 or type(expected_size) is not int or expected_size <= 0:
        raise ValueError("invalid byte budget")
    if shutil.disk_usage(dst.parent).free < max_output_bytes + RESERVE:
        raise OSError("insufficient staging space")
    fd, name = tempfile.mkstemp(dir=dst.parent, prefix=".archive-compress-")
    os.close(fd)
    temp = Path(name)
    digest = hashlib.sha256()
    count = 0
    try:
        reader = gzip.open(src,"rb") if decompress else src.open("rb")
        with reader, temp.open("wb") as raw:
            writer = raw if decompress else gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=3)
            try:
                while True:
                    block = reader.read(CHUNK)
                    if not block:
                        break
                    count += len(block)
                    if count > expected_size or (decompress and count > max_output_bytes):
                        raise ValueError("uncompressed size exceeds budget")
                    digest.update(block)
                    writer.write(block)
                    if raw.tell() > max_output_bytes:
                        raise ValueError("output exceeds budget")
            finally:
                if not decompress:
                    writer.close()
            if count != expected_size or digest.hexdigest() != expected_sha256:
                raise ValueError("original artifact integrity mismatch")
            raw.flush()
            os.fsync(raw.fileno())
        if temp.stat().st_size > max_output_bytes:
            raise ValueError("output exceeds budget")
        with temp.open("rb") as stream:
            output_digest = hashlib.file_digest(stream,"sha256").hexdigest()
        size = temp.stat().st_size
        os.link(temp,dst)
        return {"sha256":output_digest,"size":size,"original_sha256":expected_sha256,"original_size":expected_size}
    finally:
        temp.unlink(missing_ok=True)
