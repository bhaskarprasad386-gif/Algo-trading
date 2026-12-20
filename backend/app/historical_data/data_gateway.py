"""Fetch-only API for exact, pinned research sessions. No live broker imports."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time

from app.backtesting.drive_catalog_refresh import _idle
from app.backtesting import drive_parquet as drive
from app.backtesting.drive_parquet import _Ranges, _receipt, publication_lock, BLOCK, CACHE_BLOCKS, RangeIntegrityError
from app.backtesting.journal_audit import RESERVE
from app.backtesting.journal_coverage import _midnight, _window
from app.backtesting.journal_parquet import _select, COLUMNS
from app.backtesting.journal_windows import MINUTE
from .archive_registry import calendar
from .field_mapping import FIELD_PROVENANCE_KEY, resolve_field, provenance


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
        self.hits = self.downloads = self.download_bytes = self.range_requests = 0

    def _read(self, digest, size):
        target = self.root / digest
        if target.is_symlink():
            raise ValueError("unsafe cache entry")
        if target.is_file() and target.stat().st_size == size:
            data = target.read_bytes()
            if hashlib.sha256(data).hexdigest() == digest:
                return data
        return None

    def _store(self, digest, data, guard):
        size = len(data)
        target = self.root / digest
        entries = []
        for p in self.root.iterdir():
            if p.is_symlink() or not p.is_file():
                continue
            if re.fullmatch(r"\.part-[a-z0-9_]+", p.name):
                p.unlink()
            elif re.fullmatch("[0-9a-f]{64}", p.name):
                st = p.stat()
                if p != target:
                    entries.append((st.st_mtime_ns, st.st_size, p))
        used = sum(row[1] for row in entries)
        for _, n, p in sorted(entries):
            if used + size <= self.budget:
                break
            p.unlink()
            used -= n
        if shutil.disk_usage(self.root).free < RESERVE + size:
            return
        with tempfile.NamedTemporaryFile(dir=self.root, prefix=".part-", delete=False) as f:
            try:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
                _idle(guard)
                os.replace(f.name, target)
            finally:
                Path(f.name).unlink(missing_ok=True)

    def get_many(self, specs, download, guard):
        """Return a bounded contiguous prefix. Never download past a cached block or cap."""
        _idle(guard)
        if not 1 <= len(specs) <= CACHE_BLOCKS or any(
                not re.fullmatch(r"[0-9a-f]{64}", digest) or not 0 < size <= BLOCK
                for digest, size in specs):
            raise ValueError("invalid block span")
        with publication_lock(self.root):
            digest, size = specs[0]
            data = self._read(digest, size)
            if data is not None:
                self.hits += 1
                os.utime(self.root / digest, None)
                return [data]
            count = total = 0
            for digest, size in specs:
                if count and ((self.root / digest).exists() or (self.root / digest).is_symlink()):
                    break
                if total + size > self.budget:
                    break
                if (self.max_download_bytes is not None
                        and self.requested_bytes + total + size > self.max_download_bytes):
                    break
                count += 1
                total += size
            if not count:
                raise DownloadLimitExceeded("historical range download limit reached")
            # Reserve the whole request before I/O and verify every block before publication.
            self.requested_bytes += total
            self.range_requests += 1
            blocks = download(count)
            if len(blocks) != count or any(
                    len(data) != size or hashlib.sha256(data).hexdigest() != digest
                    for (digest, size), data in zip(specs[:count], blocks)):
                if len(specs) == 1:
                    raise ValueError("unverified block")
                raise RangeIntegrityError("unverified block span")
            _idle(guard)
            self.downloads += count
            self.download_bytes += total
            for (digest, _), data in zip(specs[:count], blocks):
                self._store(digest, data, guard)
            return blocks

    def get(self, digest, size, download, guard):
        return self.get_many([(digest, size)], lambda _: [download()], guard)[0]


class CachedRanges(_Ranges):
    def __init__(self, receipt, guard, disk):
        super().__init__(receipt, guard)
        self.disk = disk
        self.planned = set()

    def prepare_row_groups(self, file, fields, groups):
        """Plan only physical column chunks selected by time and projection metadata."""
        self.planned.clear()
        for i in groups:
            rg = file.metadata.row_group(i)
            for j, field in enumerate(file.schema_arrow.names):
                if field not in fields:
                    continue
                chunk = rg.column(j)
                offsets = [x for x in (chunk.dictionary_page_offset, chunk.data_page_offset)
                           if isinstance(x, int) and x > 0]
                if not offsets:
                    continue
                a = min(offsets)
                b = a + chunk.total_compressed_size
                if 0 < a < b <= self.r["bytes"]:
                    self.planned.update(range(a // BLOCK, (b - 1) // BLOCK + 1))

    def _download_span(self, first, count):
        offset = first * BLOCK
        length = min(count * BLOCK, self.r["bytes"] - offset)
        buf = bytearray()

        def append(chunk):
            if len(buf) + len(chunk) > length:
                raise RangeIntegrityError("range overflow")
            buf.extend(chunk)

        drive._transfer(["rclone", "cat", self.r["remote"], "--offset", str(offset),
                         "--count", str(length), "--retries", "1"], self.guard,
                        time.monotonic() + 180, append)
        if len(buf) != length:
            raise RangeIntegrityError("range length mismatch")
        return [bytes(buf[a:a+BLOCK]) for a in range(0, length, BLOCK)]

    def _block(self, i):
        if i in self.cache:
            return super()._block(i)
        # No speculative download outside the selected columns/time groups.
        end = i + 1
        while (i in self.planned and end in self.planned and end not in self.cache
               and end - i < CACHE_BLOCKS):
            end += 1
        specs = [(self.r["blocks"][j], min(BLOCK, self.r["bytes"] - j * BLOCK))
                 for j in range(i, end)]
        if len(specs) == 1:
            blocks = [self.disk.get(*specs[0], lambda: super(CachedRanges, self)._block(i),
                                    self.guard)]
        else:
            blocks = self.disk.get_many(specs, lambda n: self._download_span(i, n), self.guard)
        for j, data in enumerate(blocks, i):
            if j not in self.cache:
                if len(self.cache) >= CACHE_BLOCKS:
                    self.cache.popitem(last=False)
                self.cache[j] = data
        return blocks[0]


def fetch(state, *, start, end, guard, opening="09:15", closing="15:30",
          underlying=None, kind=None, symbol=None, instruments=None, columns=COLUMNS,
          fields=(), pins=None, cache=None, sessions=None, field_provenance=False):
    """Yield (day, list of dicts) in exchange order. Fields select exact, nested or documented raw payload keys."""
    if underlying not in (None, "NIFTY", "BANKNIFTY") or kind not in (None, "spot", "future", "option"):
        raise ValueError("unsupported market or type")
    if (type(field_provenance) is not bool or FIELD_PROVENANCE_KEY in fields
            or isinstance(fields, str) or not all(isinstance(f, str) and f for f in fields)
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
                    sources = {} if field_provenance else None
                    for k in fields:
                        value, path = resolve_field(obj, k)
                        row[k] = value
                        if sources is not None:
                            sources[k] = provenance(value, path)
                    if sources is not None:
                        row[FIELD_PROVENANCE_KEY] = sources
                    rows.append(row)
                _idle(guard)
                if rows:
                    yield day, rows
