"""Opt-in immutable evidence of accepted Angel One option-Greeks responses.

Capture time is the local response clock, never an exchange timestamp. This
store does not associate a capture with any WS observation or authorize a
signal. The private directory must be provisioned and retained by the caller.
"""
from __future__ import annotations

from app.market_data.shared_index_expiry import locked_option_expiry_type_allowed

from dataclasses import asdict
from hashlib import sha256
import json
from math import isfinite
import os
from pathlib import Path
import re
import stat
import tempfile

from .iv_provenance import valid_native_iv
from .universe import ResolvedOptionUniverse

MAX_BYTES = 64 * 1024
_SCOPES = {"NIFTY_WEEKLY": ("NIFTY", "WEEKLY", 26),
           "BANKNIFTY_MONTHLY": ("BANKNIFTY", "MONTHLY", 22)}


class NativeIVCaptureError(RuntimeError):
    pass


def encode_capture(session, sequence, stream, generation, universe,
                   attempted_at_ns, captured_at_ns, values):
    if (not isinstance(session, str) or not re.fullmatch(r"[0-9a-f]{32}", session)
            or type(sequence) is not int or not 0 < sequence < 2**63
            or type(generation) is not int or not 0 < generation < 2**63
            or stream not in _SCOPES or not isinstance(universe, ResolvedOptionUniverse)
            or type(attempted_at_ns) is not int or type(captured_at_ns) is not int
            or not 0 < attempted_at_ns <= captured_at_ns < 2**63):
        raise NativeIVCaptureError("invalid native capture identity")
    underlying, expiry_type, maximum = _SCOPES[stream]
    if (universe.underlying != underlying or not locked_option_expiry_type_allowed(underlying, universe.expiry_type)
            or not 1 <= len(universe.contracts) <= maximum or len(values) > len(universe.contracts)):
        raise NativeIVCaptureError("invalid native capture roster")
    expected = {(c.token, c.expiry, c.strike, c.option_type): c for c in universe.contracts}
    if (len(expected) != len(universe.contracts)
            or len({c.token for c in universe.contracts}) != len(expected)
            or any(c.exchange != "NFO" or c.expiry != universe.expiry
                   or not isinstance(c.token,str) or not c.token.strip()
                   or c.option_type not in ("CE","PE")
                   or type(c.strike) not in (float,int) or not isfinite(c.strike) or c.strike <= 0
                   or type(c.lot_size) is not int or c.lot_size <= 0 for c in universe.contracts)):
        raise NativeIVCaptureError("invalid native capture contract")
    seen = set()
    rows = []
    for value in values:
        identity = (value.token,value.expiry,value.strike,value.option_type)
        if (identity not in expected or identity in seen or value.underlying != underlying
                or value.captured_at_ns != captured_at_ns
                or not valid_native_iv(value.value,value.source,value.captured_at_ns,captured_at_ns,maximum=5.0)):
            raise NativeIVCaptureError("native capture value/contract mismatch")
        seen.add(identity)
        row = asdict(value)
        # A receipt cannot contain its own digest. Re-encoding a value from
        # an already published cache must not produce a different capture.
        row.pop("capture_digest", None)
        rows.append(row)
    try:
        encoded = json.dumps({
            "version": 1, "scope": "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING",
            "source": "ANGEL_ONE_OPTION_GREEKS", "clock": "LOCAL_RESPONSE_CAPTURE",
            "iv_unit": "DECIMAL", "session":session, "sequence":sequence,
            "stream":stream, "roster_generation":generation,
            "attempted_at_ns":attempted_at_ns,"captured_at_ns":captured_at_ns,
            "universe":asdict(universe), "expected_contracts":len(expected),
            "available_contracts":len(rows),
            "values":sorted(rows,key=lambda r:(r["strike"],r["option_type"],r["token"])),
            "authorizes_signals":False, "orders_enabled":False,
        },sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode("ascii")
    except (TypeError,ValueError,OverflowError) as exc:
        raise NativeIVCaptureError("invalid native capture encoding") from exc
    if len(encoded)>MAX_BYTES:
        raise NativeIVCaptureError("native capture exceeds byte bound")
    return encoded


class NativeIVCaptureStore:
    """Content-addressed immutable receipts; no per-tick DB or broker calls.

    No file enumeration or unbounded in-memory index. A receipt is returned
    only after file and directory fsync. Total retention is operator-managed;
    no automatic deletion or production activation.
    """
    def __init__(self,directory):
        self.directory=Path(directory).resolve(strict=True)
        if not self.directory.is_dir():
            raise NativeIVCaptureError("native capture directory required")

    def _path(self,digest):
        if not isinstance(digest,str) or not re.fullmatch(r"[0-9a-f]{64}",digest):
            raise NativeIVCaptureError("invalid native capture digest")
        return self.directory/(digest+".json")

    def _read(self,digest):
        try:
            fd=os.open(self._path(digest),os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
            with os.fdopen(fd,"rb") as source:
                info=os.fstat(source.fileno())
                if not stat.S_ISREG(info.st_mode) or not 0<info.st_size<=MAX_BYTES:
                    raise NativeIVCaptureError("invalid native capture file")
                encoded=source.read(MAX_BYTES+1)
        except OSError as exc:
            raise NativeIVCaptureError("native capture unavailable") from exc
        if len(encoded)>MAX_BYTES or sha256(encoded).hexdigest()!=digest:
            raise NativeIVCaptureError("native capture checksum mismatch")
        return encoded

    def __call__(self,*capture):
        encoded=encode_capture(*capture)
        digest=sha256(encoded).hexdigest()
        path=self._path(digest)
        temporary=None
        try:
            if not path.exists():
                with tempfile.NamedTemporaryFile(dir=self.directory,prefix=".iv-capture-",delete=False) as output:
                    temporary=Path(output.name)
                    output.write(encoded)
                    output.flush()
                    os.fsync(output.fileno())
                try:
                    os.link(temporary,path)
                except FileExistsError:
                    pass
            if self._read(digest)!=encoded:
                raise NativeIVCaptureError("native capture differs")
            fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            fd=os.open(self.directory,os.O_RDONLY|os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            return digest
        except OSError as exc:
            raise NativeIVCaptureError("native capture publication failed") from exc
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def read(self,digest):
        """Read exact content by known receipt, not approximate time lookup."""
        try:
            return json.loads(self._read(digest))
        except (ValueError,UnicodeError,RecursionError) as exc:
            raise NativeIVCaptureError("invalid native capture JSON") from exc


def verify_native_sample_receipt(sample, store):
    """Validate an explicitly carried receipt, never search by approximate time.

    This verifies the exact REST response used by a sample, not its journal
    arrival sequence. A legacy restored row has no digest and is unproven.
    """
    digest = sample.native_iv_capture_digest
    if digest is None:
        raise NativeIVCaptureError("native sample receipt absent")
    capture = store.read(digest)
    if (not isinstance(capture, dict) or capture.get("version") != 1
            or capture.get("scope") != "ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING"
            or capture.get("source") != "ANGEL_ONE_OPTION_GREEKS"
            or capture.get("clock") != "LOCAL_RESPONSE_CAPTURE"
            or capture.get("iv_unit") != "DECIMAL"
            or not isinstance(capture.get("values"), list)
            or len(capture["values"]) > 26
            or not valid_native_iv(sample.iv, sample.iv_source, sample.iv_timestamp_ns,
                                   sample.sampled_at_ns)):
        raise NativeIVCaptureError("invalid native sample capture evidence")
    identity = (sample.underlying, sample.expiry, sample.strike, sample.option_type, sample.token)
    matched = [row for row in capture["values"] if isinstance(row, dict)
               and tuple(row.get(field) for field in ("underlying","expiry","strike","option_type","token")) == identity]
    if len(matched) != 1:
        raise NativeIVCaptureError("native sample contract not uniquely captured")
    row = matched[0]
    if (row.get("captured_at_ns") != sample.iv_timestamp_ns
            or capture.get("captured_at_ns") != sample.iv_timestamp_ns
            or not valid_native_iv(row.get("value"), row.get("source"), row.get("captured_at_ns"),
                                   sample.sampled_at_ns, maximum=5.0)
            or round(row["value"] * 100.0, 4) != sample.iv):
        raise NativeIVCaptureError("native sample value or clock mismatch")
    return {"digest": digest, "session": capture["session"], "sequence": capture["sequence"],
            "roster_generation": capture["roster_generation"], "captured_at_ns": sample.iv_timestamp_ns,
            "scope": "EXACT_REST_RECEIPT_NOT_JOURNAL_SEQUENCE", "authorizes_signals": False}



class DailyNativeIVHistory:
    """Private date partitions; disk failure is reported by the existing REST cache.

    No new thread, REST request, scanner lock, source deletion or broker socket.
    The root must already exist and be accessible to the application account.
    """
    def __init__(self, directory):
        self.root = Path(directory)
        if not self.root.is_absolute():
            raise NativeIVCaptureError("absolute history directory required")

    def __call__(self, *capture):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        import shutil

        if (self.root.is_symlink() or not self.root.is_dir()
                or self.root.stat().st_mode & 0o077):
            raise NativeIVCaptureError("private history root required")
        if shutil.disk_usage(self.root).free < 2 * 1024**3:
            raise NativeIVCaptureError("native IV disk reserve reached")
        day = datetime.fromtimestamp(capture[6] // 1_000_000_000,
                                     ZoneInfo("Asia/Kolkata")).date()
        folder = self.root / day.isoformat()
        folder.mkdir(mode=0o700, exist_ok=True)
        if folder.is_symlink() or folder.stat().st_mode & 0o077:
            raise NativeIVCaptureError("private history partition required")
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return NativeIVCaptureStore(folder)(*capture)


def configured_history_sink(directory: str):
    # Defer validation/I/O to the existing capture failure boundary. A bad
    # configured path must never prevent the live IV runtime from starting.
    if not directory:
        return None

    def persist(*capture):
        return DailyNativeIVHistory(directory)(*capture)

    return persist
