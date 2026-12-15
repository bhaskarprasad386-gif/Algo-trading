"""Common advisory index levels for scanner status consumers, never tick admission."""
from copy import deepcopy
import os
from threading import Lock
import time

from app.scanner.vptx_daily_context import DailyContextReader

_reader=DailyContextReader()
_lock=Lock()


def shared_context(now_ms=None):
    """One bounded file read per process/local date, no network or history scan."""
    if not _lock.acquire(blocking=False):
        return {"quality":"UNAVAILABLE"}
    try:
        snapshot=_reader.snapshot_for(time.time_ns()//1_000_000 if now_ms is None else now_ms)
        if snapshot is None:
            return {"quality":"UNAVAILABLE"}
        result={"quality":"PREVIOUS_SESSION_INDEX_LEVELS","for_session":snapshot["for_session"],
                "previous_session":snapshot["previous_session"],
                "indices":deepcopy(snapshot["indices"]),"advisory_only":True}
        if "month_context" in snapshot:
            result["month_context"]=deepcopy(snapshot["month_context"])
        return result
    except Exception:
        return {"quality":"UNAVAILABLE"}
    finally:
        _lock.release()


def optional_status_context(now_ms=None):
    if os.environ.get("INDEX_DAILY_CONTEXT")!="1":
        return {}
    return {"daily_index_context":shared_context(now_ms)}


def iv_status_evidence(runtime,now_ms):
    """Read an already captured spot snapshot, never touch the IV hot path."""
    if os.environ.get("INDEX_DAILY_CONTEXT")!="1" or not isinstance(runtime,dict):
        return {}
    if not _lock.acquire(blocking=False):
        return {}
    try:
        from app.scanner.common_daily_evidence import iv_evidence
        feed=runtime.get("spot_feed") or {}
        spots=feed.get("spot") or {}
        return {symbol:iv_evidence(_reader.view(now_ms,symbol,
                spots.get(symbol) if runtime.get("status")=="RUNNING" else None))
                for symbol in ("NIFTY","BANKNIFTY")}
    except Exception:
        return {}
    finally:
        _lock.release()
