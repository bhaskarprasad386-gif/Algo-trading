"""Pinned, prior-session index levels. Read only from the existing local EOD archive.

Only the supervisor loads files, once per successful session load (bounded retries
for missing context). Tick evaluation and detached
replay receive a validated small snapshot; never download or read on a tick.
Weekly ranges are observed prior-calendar-week sessions, not certified calendars.
"""
from datetime import datetime, timedelta, time
from math import isfinite
import json
import os
from pathlib import Path
import stat

from .vptx_daily_context import CACHE_PATH, IST, SYMBOLS, day, validate, load_cache
from .common_futures_compact import source_day

CONTRACT = "impulse-prior-structure-v1"
MAX_ROLLING_BYTES = 32768
FIELDS = ("previous_high", "previous_low", "weekly_high", "weekly_low")


def prior_week(trading):
    monday = trading - timedelta(days=trading.weekday())
    return monday - timedelta(days=7), monday - timedelta(days=1)


def validate_structure(raw):
    if (type(raw) is not dict or set(raw) != {
            "contract", "source", "for_session", "previous_session", "weekly_first_session",
            "weekly_last_session", "weekly_observations", "indices"}
            or raw["contract"] != CONTRACT or raw["source"] != "NSE_AUTHORIZED_EOD"):
        raise ValueError("invalid prior structure contract")
    trading, previous = day(raw["for_session"]), day(raw["previous_session"])
    first, last = day(raw["weekly_first_session"]), day(raw["weekly_last_session"])
    lo, hi = prior_week(trading)
    count = raw["weekly_observations"]
    if (not trading-timedelta(days=30) <= previous < trading
            or not lo <= first <= last <= hi or last > previous
            or type(count) is not int or not 1 <= count <= (last-first).days+1):
        raise ValueError("invalid prior structure chronology")
    indices = raw["indices"]
    if type(indices) is not dict or set(indices) != set(SYMBOLS):
        raise ValueError("missing index structure")
    clean = {}
    for symbol,row in indices.items():
        if (type(row) is not dict or set(row) != set(FIELDS)
                or any(type(v) not in (int,float) or not isfinite(v) or v <= 0
                       for v in row.values())
                or not row["previous_high"] > row["previous_low"]
                or not row["weekly_high"] > row["weekly_low"]):
            raise ValueError("invalid index structure geometry")
        if lo <= previous <= hi and (last != previous or
                row["weekly_low"] > row["previous_low"] or
                row["weekly_high"] < row["previous_high"]):
            raise ValueError("weekly structure conflicts with prior session")
        clean[symbol] = dict(row)
    return {**raw,"indices":clean}


def build_structure(cache, rolling, trading):
    daily = validate(cache,trading)
    if (type(rolling) is not dict or rolling.get("version") != 1
            or day(rolling["for_session"]) != trading
            or type(rolling.get("source_id")) is not str
            or len(rolling["source_id"]) != 64
            or any(c not in "0123456789abcdef" for c in rolling["source_id"])):
        raise ValueError("invalid rolling structure source")
    rows = rolling["rows"]
    if type(rows) is not dict or not 1 <= len(rows) <= 30:
        raise ValueError("invalid rolling structure rows")
    previous = daily["previous_session"]
    if max(rows) != previous or rows[previous] != daily["indices"]:
        raise ValueError("rolling/daily snapshot mismatch")
    lo,hi = prior_week(trading)
    weekly = []
    for stamp in sorted(rows):
        d = day(stamp)
        if not trading-timedelta(days=30) <= d < trading:
            raise ValueError("invalid rolling date")
        validate({"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":trading.isoformat(),
                  "previous_session":stamp,"indices":rows[stamp]},trading)
        if lo <= d <= hi:
            weekly.append(stamp)
    if not weekly:
        raise ValueError("prior week not observed")
    indices = {}
    for symbol in SYMBOLS:
        row = daily["indices"][symbol]
        indices[symbol] = {"previous_high":row["high"],"previous_low":row["low"],
            "weekly_high":max(rows[d][symbol]["high"] for d in weekly),
            "weekly_low":min(rows[d][symbol]["low"] for d in weekly)}
    return validate_structure({"contract":CONTRACT,"source":"NSE_AUTHORIZED_EOD",
        "for_session":trading.isoformat(),"previous_session":previous,
        "weekly_first_session":weekly[0],"weekly_last_session":weekly[-1],
        "weekly_observations":len(weekly),"indices":indices})


def _classify_load_error(exc: Exception) -> tuple[str, str]:
    if isinstance(exc, PermissionError):
        return "PERMISSION_DENIED", "PERMISSION_ERROR"
    if isinstance(exc, FileNotFoundError):
        return "MISSING", "MISSING_ROLLING_HISTORY"
    if isinstance(exc, json.JSONDecodeError):
        return "INVALID", "CORRUPT_CACHE"
    msg = str(exc)
    if "wrong target session" in msg:
        return "STALE", "WRONG_TARGET_SESSION"
    if "not a completed prior session" in msg:
        return "STALE", "NOT_COMPLETED_PRIOR_SESSION"
    if "prior week not observed" in msg:
        return "INVALID", "PRIOR_WEEK_UNOBSERVED"
    if "rolling/daily snapshot mismatch" in msg:
        return "INVALID", "ROLLING_DAILY_MISMATCH"
    return "INVALID", "INVALID_STRUCTURE_SCHEMA"


def load_structure_diagnostic(cache_path, trading):
    """Bounded local regular-file reads with explicit missing/stale/invalid classification."""
    try:
        fd = os.open(cache_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return None, "INVALID", "NON_REGULAR_DAILY_CACHE"
            raw_daily = stream.read(4096 + 1)
        if len(raw_daily) > 4096:
            return None, "INVALID", "OVERSIZED_DAILY_CACHE"
        cache = validate(json.loads(raw_daily), trading)
    except FileNotFoundError:
        return None, "MISSING", "MISSING_DAILY_CACHE"
    except PermissionError:
        return None, "PERMISSION_DENIED", "PERMISSION_ERROR"
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError, json.JSONDecodeError) as exc:
        status, reason = _classify_load_error(exc)
        return None, status, reason

    try:
        path = Path(cache_path).parent / "common-index-history.json"
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return None, "INVALID", "NON_REGULAR_ROLLING_HISTORY"
            raw = stream.read(MAX_ROLLING_BYTES + 1)
        if len(raw) > MAX_ROLLING_BYTES:
            return None, "INVALID", "OVERSIZED_ROLLING_HISTORY"
        snapshot = build_structure(cache, json.loads(raw), trading)
        return snapshot, "LOADED", None
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError, json.JSONDecodeError) as exc:
        status, reason = _classify_load_error(exc)
        return None, status, reason


def load_structure(cache_path, trading):
    """Bounded local regular-file reads; wrong-session/partial data is unavailable."""
    snapshot, _, _ = load_structure_diagnostic(cache_path, trading)
    return snapshot


class ImpulseStructureReader:
    # Missing local EOD files can arrive after the first supervisor attempt.
    # Retry only missing context, never on individual ticks or via network.
    RETRY_NS = 60_000_000_000

    def __init__(self,path=CACHE_PATH,*,loader=load_structure):
        self.path,self.loader=path,loader
        self.loaded_day=None
        self.snapshot=None
        self.next_retry_ns=0
        self.status="UNINITIALIZED"
        self.reason=None

    def snapshot_for(self,wall_ns):
        now=datetime.fromtimestamp(wall_ns/1e9,IST)
        if now.date()!=self.loaded_day:
            self.snapshot=None
            self.loaded_day=now.date()
            self.next_retry_ns=0
            self.status="PRE_OPEN_WAITING" if now.time()<time(9,0) else "UNINITIALIZED"
            self.reason=None
        if now.time()<time(9,0) and self.snapshot is None:
            self.status="PRE_OPEN_WAITING"
            self.reason=None
        if (now.time()>=time(9,0) and self.snapshot is None
                and wall_ns>=self.next_retry_ns):
            self.next_retry_ns=wall_ns+self.RETRY_NS
            if self.loader is load_structure:
                self.snapshot,self.status,self.reason=load_structure_diagnostic(self.path,self.loaded_day)
            else:
                self.snapshot=self.loader(self.path,self.loaded_day)
                self.status="LOADED" if self.snapshot is not None else "UNAVAILABLE"
                self.reason=None if self.snapshot is not None else "STRUCTURE_LOAD_RETURNED_NONE"
        return self.snapshot

    def diagnostics(self):
        return {
            "available": self.snapshot is not None,
            "status": self.status,
            "reason": self.reason,
            "for_session": self.snapshot.get("for_session") if isinstance(self.snapshot, dict) else (self.loaded_day.isoformat() if self.loaded_day else None),
            "previous_session": self.snapshot.get("previous_session") if isinstance(self.snapshot, dict) else None,
        }


def session_matches(stamp, session):
    """Trading-day provenance, not a quote-age or elapsed-time cutoff."""
    return type(stamp) is int and 0 < stamp < 10**19 and source_day(stamp)==session


def directional_room(structure,underlying,session,current,sign,target):
    if (not structure or structure.get("for_session")!=session or
            underlying not in structure.get("indices",{}) or sign not in (-1,1)):
        return None
    row=structure["indices"][underlying]
    names=("previous_high","weekly_high") if sign>0 else ("previous_low","weekly_low")
    ahead=[(sign*(row[name]-current),name,row[name]) for name in names
           if sign*(row[name]-current)>=0]
    nearest=min(ahead) if ahead else None
    return {"session":session,"previous_session":structure["previous_session"],
            "weekly_first_session":structure["weekly_first_session"],
            "weekly_last_session":structure["weekly_last_session"],
            "weekly_observations":structure["weekly_observations"],
            "nearest_level":nearest[2] if nearest else None,
            "level_kind":nearest[1] if nearest else None,
            "room_points":nearest[0] if nearest else None,
            "target_room_ok":nearest is None or nearest[0]>=sign*(target-current)}
