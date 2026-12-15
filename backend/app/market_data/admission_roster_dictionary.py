"""Opt-in content-addressed durable descriptor dictionary.

Files are immutable canonical JSON, one per distinct descriptor roster. The
caller provisions a private directory on durable storage. Publication completes
before any tick can reference a digest. Never use this as socket/live authority.
"""
from __future__ import annotations

from dataclasses import asdict
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import tempfile

from .contracts import InstrumentKey
from .registry import InstrumentDescriptor
from .shared_admission_roster import AdmissionRosterStamp

MAX_BYTES = 256 * 1024
MAX_DESCRIPTORS = 128


class RosterDictionaryError(RuntimeError):
    pass


def _encode(descriptors):
    items = tuple(descriptors)
    if len(items) > MAX_DESCRIPTORS or any(not isinstance(item, InstrumentDescriptor) for item in items):
        raise RosterDictionaryError("invalid descriptor roster size or type")
    keys = [item.key.value for item in items]
    if len(set(keys)) != len(keys):
        raise RosterDictionaryError("duplicate descriptor key")
    for item in items:
        if (item.exchange != item.key.exchange or item.segment != item.key.segment
                or item.preferred_socket_lane is None or not item.symbol
                or len(item.symbol) > 256):
            raise RosterDictionaryError("invalid shared descriptor identity")
        if item.instrument_type == "option":
            if (item.option_type not in ("CE", "PE") or not item.expiry
                    or type(item.strike) not in (int, float) or item.strike <= 0
                    or type(item.lot_size) is not int or item.lot_size <= 0):
                raise RosterDictionaryError("invalid option descriptor")
        if item.instrument_type == "future" and not item.expiry:
            raise RosterDictionaryError("invalid future descriptor")
    try:
        encoded = json.dumps({"version": 1, "descriptors": [
            asdict(item) for item in sorted(items, key=lambda x: x.key.value)
        ]}, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")
    except (TypeError, ValueError, OverflowError) as exc:
        raise RosterDictionaryError("invalid descriptor encoding") from exc
    if len(encoded) > MAX_BYTES:
        raise RosterDictionaryError("descriptor roster exceeds byte bound")
    return encoded


class AdmissionRosterDictionary:
    def __init__(self, directory):
        self.directory = Path(directory).resolve(strict=True)
        if not self.directory.is_dir():
            raise RosterDictionaryError("descriptor dictionary directory required")
        # Single control-plane writer; no unbounded cache of past rosters.
        self._last_registered = None

    def _path(self, digest):
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise RosterDictionaryError("invalid descriptor digest")
        return self.directory / (digest + ".json")

    def _read(self, digest):
        path = self._path(digest)
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as source:
                info = os.fstat(source.fileno())
                if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_BYTES:
                    raise RosterDictionaryError("invalid descriptor dictionary file")
                encoded = source.read(MAX_BYTES + 1)
        except OSError as exc:
            raise RosterDictionaryError("descriptor dictionary unavailable") from exc
        if len(encoded) > MAX_BYTES or sha256(encoded).hexdigest() != digest:
            raise RosterDictionaryError("descriptor dictionary checksum mismatch")
        return encoded

    def register(self, descriptors):
        encoded = _encode(descriptors)
        digest = sha256(encoded).hexdigest()
        path = self._path(digest)
        # A repeated control-plane sync of the same immutable roster does not
        # need another disk write. Recheck bytes in case of external damage.
        if self._last_registered == digest:
            if self._read(digest) != encoded:
                raise RosterDictionaryError("descriptor dictionary differs")
            return digest
        temporary = None
        try:
            if not path.exists():
                with tempfile.NamedTemporaryFile(dir=self.directory, prefix=".roster-", delete=False) as output:
                    temporary = Path(output.name)
                    output.write(encoded)
                    output.flush()
                    os.fsync(output.fileno())
                try:
                    os.link(temporary, path)  # never replace existing content
                except FileExistsError:
                    pass
            if self._read(digest) != encoded:
                raise RosterDictionaryError("descriptor dictionary differs")
            # Also fence pre-existing files that might have survived an
            # interrupted publication. No reference returned before fsync.
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            directory_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            self._last_registered = digest
            return digest
        except OSError as exc:
            raise RosterDictionaryError("descriptor publication failed") from exc
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def resolve(self, stamp: AdmissionRosterStamp):
        if not isinstance(stamp, AdmissionRosterStamp) or stamp.descriptor_sha256 is None:
            raise RosterDictionaryError("descriptor reference absent")
        encoded = self._read(stamp.descriptor_sha256)
        try:
            raw = json.loads(encoded)
            if (type(raw) is not dict or set(raw) != {"version", "descriptors"}
                    or type(raw["version"]) is not int or raw["version"] != 1
                    or type(raw["descriptors"]) is not list or len(raw["descriptors"]) > MAX_DESCRIPTORS):
                raise ValueError("invalid dictionary schema")
            descriptors = tuple(InstrumentDescriptor(
                **{**row, "key": InstrumentKey(**row["key"])}) for row in raw["descriptors"])
            if _encode(descriptors) != encoded:
                raise ValueError("noncanonical dictionary")
            expected = AdmissionRosterStamp.for_keys(stamp.epoch, stamp.revision,
                (item.key.value for item in descriptors), descriptor_sha256=stamp.descriptor_sha256)
            if expected != stamp:
                raise ValueError("descriptor membership mismatch")
        except (ValueError, TypeError, KeyError, AttributeError, RecursionError) as exc:
            raise RosterDictionaryError("invalid descriptor dictionary or membership") from exc
        return descriptors
