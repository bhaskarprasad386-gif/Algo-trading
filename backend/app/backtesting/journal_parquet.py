"""Optional local research partitions. The caller keeps the trusted export receipt."""
from contextlib import closing
from datetime import date, datetime
import hashlib
import os
from pathlib import Path
import shutil
import sqlite3
import time

from .drive_catalog_refresh import _idle
from .journal_audit import IST, RESERVE
from .journal_schedule import schedule_hint

from .journal_rows import COLUMNS, RowDigest, ordered_rows

BATCH = 1024


def _arrow():
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError("install backend/requirements-parquet.txt for export") from exc
    return pa, pq


def preflight(session):
    if schedule_hint(date.fromisoformat(session)) not in ("REGULAR", "SPECIAL_SESSION"):
        raise ValueError("journal date requires calendar review")
    _arrow()


def _digest(stream, check):
    h = hashlib.sha256()
    while True:
        check()
        data = stream.read(4 * 1024**2)
        if not data:
            return h.hexdigest()
        h.update(data)


def export_detached(db_path, snapshot, details, manifest_hash, guard, deadline, *, transient=False):
    """Called only inside the verified private restore directory."""
    preflight(snapshot.session)
    if details["audit_status"] != "COVERAGE_REVIEW" or details["later_trade_rows"]:
        raise ValueError("insufficient or conflicting session evidence")
    pa, pq = _arrow()
    folder = db_path.parent
    temp = folder / "export.partial"
    target = (folder if transient else folder.parent) / f"{snapshot.session}-{manifest_hash}.parquet"
    start = int(datetime.combine(date.fromisoformat(snapshot.session),
                                 datetime.min.time(), IST).timestamp()) * 10**9
    schema = pa.schema([
        pa.field(name, pa.int64() if name in ("timestamp_ns", "sequence", "ingested_at_ns")
                 else pa.string(), nullable=name == "sequence") for name in COLUMNS
    ], metadata={"manifest_sha256": manifest_hash, "session": snapshot.session,
                 "coverage": "UNKNOWN", "format": "journal-v1"})

    def check():
        _idle(guard)
        if time.monotonic() >= deadline:
            raise TimeoutError("export deadline reached")

    def space():
        check()
        if shutil.disk_usage(folder).free < RESERVE + 64 * 1024**2:
            raise OSError("insufficient parquet scratch space")

    space()
    rows = 0
    with closing(sqlite3.connect(db_path.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA cache_size=-8192")
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 4 * 1024**2)
        cursor = ordered_rows(db)
        with pq.ParquetWriter(temp, schema, compression="zstd", compression_level=3,
                              use_dictionary=["instrument", "source", "timeframe"],
                              write_page_checksum=True) as writer:
            while True:
                batch = []
                payload_bytes = 0
                for row in cursor:
                    batch.append(row)
                    payload_bytes += len(row[5])
                    if len(batch) >= BATCH or payload_bytes >= 8 * 1024**2:
                        break
                if not batch:
                    break
                space()
                if batch[0][3] < start or batch[-1][3] >= start + 86400 * 10**9:
                    raise ValueError("cross-session timestamp")
                table = pa.Table.from_arrays([pa.array(values, type=field.type)
                                              for values, field in zip(zip(*batch), schema)],
                                             schema=schema)
                writer.write_table(table)
                rows += len(batch)
    with temp.open("rb") as stream:
        parquet = pq.ParquetFile(stream, page_checksum_verification=True)
        if rows != snapshot.records or not parquet.schema_arrow.equals(schema, check_metadata=True):
            raise ValueError("Parquet schema or source count mismatch")
        readback = RowDigest()
        for chunk in parquet.iter_batches(batch_size=BATCH, use_threads=False):
            check()
            for row in zip(*(col.to_pylist() for col in chunk.columns)):
                readback.add(row)
        if readback.finish(rows) != details["journal_rows_sha256"]:
            raise ValueError("Parquet row digest mismatch")
        stream.seek(0)
        digest = _digest(stream, check)
        os.fsync(stream.fileno())
    check()
    os.replace(temp, target)
    return dict(journal_rows_sha256=details["journal_rows_sha256"],
                path=str(target.resolve()), sha256=digest, records=rows,
                session=snapshot.session, manifest_sha256=manifest_hash,
                bytes=target.stat().st_size, replay_qualified=False)


def read_journal_batches(receipt, *, guard, start_ns, end_ns, instruments=None, columns=COLUMNS):
    """Verify pinned local bytes, then select [start_ns, end_ns) in timestamp order."""
    path = Path(receipt["path"])
    if path.is_symlink() or not path.is_file():
        raise ValueError("invalid partition")
    _idle(guard)
    with path.open("rb") as stream:
        if _digest(stream, lambda: _idle(guard)) != receipt["sha256"]:
            raise ValueError("Parquet digest mismatch")
        stream.seek(0)
        yield from _select(stream, receipt, guard, start_ns, end_ns, instruments, columns)


def _select(stream, receipt, guard, start_ns, end_ns, instruments, columns):
    if type(start_ns) is not int or type(end_ns) is not int or start_ns >= end_ns:
        raise ValueError("invalid nanosecond window")
    if (not columns or isinstance(columns, str) or len(set(columns)) != len(columns)
            or set(columns) - set(COLUMNS)):
        raise ValueError("invalid projection")
    if instruments is not None and (not instruments or isinstance(instruments, str)
                                    or not all(isinstance(i, str) and i for i in instruments)):
        raise ValueError("invalid instrument list")
    _idle(guard)
    pa, pq = _arrow()
    import pyarrow.compute as pc
    fields = list(dict.fromkeys([*columns, "timestamp_ns", "instrument"]))
    wanted = None if instruments is None else pa.array(instruments, type=pa.string())
    file = pq.ParquetFile(stream, page_checksum_verification=True)
    if tuple(file.schema_arrow.names) != tuple(COLUMNS):
        raise ValueError("unexpected journal column order")
    meta = file.schema_arrow.metadata
    if (meta[b"manifest_sha256"].decode() != receipt["manifest_sha256"]
            or meta[b"session"].decode() != receipt["session"]
            or file.metadata.num_rows != receipt["records"]):
        raise ValueError("partition identity mismatch")
    groups = []
    for i in range(file.num_row_groups):
        _idle(guard)
        stats = file.metadata.row_group(i).column(COLUMNS.index("timestamp_ns")).statistics
        if stats and stats.has_min_max and (stats.max < start_ns or stats.min >= end_ns):
            continue
        groups.append(i)
    prepare = getattr(stream, "prepare_row_groups", None)
    if prepare is not None:
        prepare(file, fields, groups)
    for i in groups:
        _idle(guard)
        for batch in file.iter_batches(batch_size=BATCH, row_groups=[i],
                                        columns=fields, use_threads=False):
            ts = batch.column("timestamp_ns")
            mask = pc.and_(pc.greater_equal(ts, start_ns), pc.less(ts, end_ns))
            if wanted is not None:
                mask = pc.and_(mask, pc.is_in(batch.column("instrument"), value_set=wanted))
            result = batch.filter(mask).select(list(columns))
            _idle(guard)
            if result.num_rows:
                yield result
