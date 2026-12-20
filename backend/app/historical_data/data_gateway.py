"""Fetch-only API for exact, pinned research sessions. No live broker imports."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tempfile

from app.backtesting.drive_catalog_refresh import _idle
from app.backtesting.drive_parquet import _Ranges, _receipt, publication_lock, BLOCK
from app.backtesting.journal_audit import RESERVE
from app.backtesting.journal_coverage import _midnight, _window
from app.backtesting.journal_parquet import _select, COLUMNS
from app.backtesting.journal_windows import MINUTE
from .archive_registry import calendar


class DownloadLimitExceeded(RuntimeError):
    """The next missing range would exceed the caller's transfer allowance."""


class BlockCache:
    """Private disposable cache. Resume at verified block boundaries."""
    def __init__(self, state, budget=512 << 20, *, max_download_bytes=None):
        if max_download_bytes is not None and (
                type(max_download_bytes) is not int or max_download_bytes < 0):
            raise ValueError("expected a nonnegative byte limit")
        self.max_download_bytes = max_download_bytes
        self.requested_bytes = 0
        if type(budget) is not int or budget < BLOCK:
            raise ValueError("cache needs at least one block")
        self.root = Path(state) / "verified-blocks-v1"
        if self.root.is_symlink():
            raise ValueError("unsafe cache")
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.budget = budget
        self.hits = self.downloads = self.download_bytes = 0

    def get(self, digest, size, download, guard):
        _idle(guard)
        if not re.fullmatch("[0-9a-f]{64}", digest) or not 0 < size <= BLOCK:
            raise ValueError("invalid block")
        target = self.root / digest
        with publication_lock(self.root):
            if target.is_symlink():
                raise ValueError("unsafe cache entry")
            if target.is_file() and target.stat().st_size == size:
                data = target.read_bytes()
                if hashlib.sha256(data).hexdigest() == digest:
                    self.hits += 1
                    os.utime(target, None)
                    return data
            # Reserve before I/O so interrupted requests cannot bypass the cap.
            if (self.max_download_bytes is not None
                    and self.requested_bytes + size > self.max_download_bytes):
                raise DownloadLimitExceeded("historical range download limit reached")
            self.requested_bytes += size
            data = download()
            if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
                raise ValueError("unverified block")
            self.downloads += 1
            self.download_bytes += size
            _idle(guard)
            entries = []
            for p in self.root.iterdir():
                if p.is_symlink() or not p.is_file():
                    continue
                if re.fullmatch(r"\.part-[a-z0-9_]+", p.name):
                    p.unlink()
                elif re.fullmatch("[0-9a-f]{64}", p.name):
                    st = p.stat()
                    entries.append((st.st_mtime_ns, st.st_size, p))
            used = sum(row[1] for row in entries)
            for _, n, p in sorted(entries):
                if used + size <= self.budget:
                    break
                p.unlink()
                used -= n
            if shutil.disk_usage(self.root).free < RESERVE + size:
                return data
            with tempfile.NamedTemporaryFile(dir=self.root, prefix=".part-", delete=False) as f:
                try:
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
                    _idle(guard)
                    os.replace(f.name, target)
                finally:
                    Path(f.name).unlink(missing_ok=True)
            return data


class CachedRanges(_Ranges):
    def __init__(self, receipt, guard, disk):
        super().__init__(receipt, guard)
        self.disk = disk

    def _block(self, i):
        if i in self.cache:
            return super()._block(i)
        size = min(BLOCK, self.r["bytes"] - i * BLOCK)
        fetch = super()._block
        data = self.disk.get(self.r["blocks"][i], size, lambda: fetch(i), self.guard)
        if i not in self.cache:
            if len(self.cache) >= 4:
                self.cache.popitem(last=False)
            self.cache[i] = data
        return data


def fetch(state, *, start, end, guard, opening="09:15", closing="15:30",
          underlying=None, kind=None, symbol=None, instruments=None, columns=COLUMNS,
          fields=(), pins=None, cache=None, sessions=None):
    """Yield (day, list of dicts) in exchange order. Fields select top-level payload keys."""
    if underlying not in (None, "NIFTY", "BANKNIFTY") or kind not in (None, "spot", "future", "option"):
        raise ValueError("unsupported market or type")
    if (isinstance(fields, str) or not all(isinstance(f, str) and f for f in fields)
            or len(set(fields)) != len(fields) or set(fields).intersection(COLUMNS)
            or not columns or isinstance(columns, str) or set(columns)-set(COLUMNS)
            or len(set(columns)) != len(columns)):
        raise ValueError("invalid fields")
    a, b = _window(opening, closing)
    schedule = dict(calendar(start, end))
    if sessions is None:
        if any(v not in ("REGULAR", "HOLIDAY", "WEEKEND") for v in schedule.values()):
            raise ValueError("supply explicit sessions and hours for calendar exceptions")
        sessions = [d for d, v in schedule.items() if v == "REGULAR"]
    if (not sessions or isinstance(sessions, str) or set(sessions)-schedule.keys()
            or set(pins or {})-set(sessions)):
        raise ValueError("invalid session selection")
    _idle(guard)
    plan = {d: _receipt(state, d, (pins or {}).get(d))["sha256"] for d in sorted(set(sessions))}
    disk = cache if cache is not None else BlockCache(state)
    filters = dict(underlying=underlying, instrument_type="index" if kind == "spot" else kind,
                   symbol=symbol)
    filters = {k: v for k, v in filters.items() if v is not None}
    wanted = list(columns)
    if (filters or fields) and "payload_json" not in wanted:
        wanted.append("payload_json")
    for day, pin in plan.items():
        _idle(guard)
        r = _receipt(state, day, pin)
        base = _midnight(day)
        with CachedRanges(r, guard, disk) as stream:
            for batch in _select(stream, r, guard, base+a*MINUTE, base+b*MINUTE,
                                 instruments, wanted):
                rows = []
                for row in batch.to_pylist():
                    obj = json.loads(row["payload_json"]) if fields or filters else {}
                    if any(obj.get(k) != v for k, v in filters.items()):
                        continue
                    if "payload_json" not in columns:
                        row.pop("payload_json", None)
                    row.update({k: obj.get(k) for k in fields})
                    rows.append(row)
                _idle(guard)
                if rows:
                    yield day, rows
