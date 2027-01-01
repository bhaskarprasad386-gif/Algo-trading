"""Read exact historical allocator floors without writable catalog bootstrap."""

from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from time import monotonic

# Existing shards are provisioned only by explicit offline maintenance.
# The isolated parent's absolute startup deadline remains the hard limit.
_LOG = logging.getLogger(__name__)
_SEQUENCE_INDEX = "idx_data_catalog_source_instrument_timeframe_sequence"
_FAST_SEQUENCE_INDEX = "idx_data_catalog_source_timeframe_sequence"
FAST_SEQUENCE_INDEX_SQL = (
    f"CREATE INDEX {_FAST_SEQUENCE_INDEX} "
    "ON data_catalog(source,timeframe,sequence)"
)
_RECEIVE_INDEX = "sqlite_autoindex_callback_observation_identity_1"
RECEIVE_FLOOR_INDEX = "idx_callback_receive_identity_floor"
RECEIVE_FLOOR_INDEX_SQL = (
    f"CREATE INDEX {RECEIVE_FLOOR_INDEX} "
    "ON callback_observation_identity(receive_identity_ns)"
)


def has_receive_floor_index(connection: sqlite3.Connection) -> bool:
    """Only a complete, single-column non-partial B-tree qualifies."""
    return _complete_index(connection, "callback_observation_identity",
                           RECEIVE_FLOOR_INDEX, ("receive_identity_ns",))


def _complete_index(connection: sqlite3.Connection, table: str, index: str, columns: tuple[str, ...]) -> bool:
    # Only fixed internal SQL identifiers are passed here. A partial index
    # must never be used for the global floor, even if its columns match.
    return (
        any(row[1] == index and not row[4] for row in connection.execute(f"PRAGMA index_list({table})"))
        and tuple(row[2] for row in connection.execute(f"PRAGMA index_info({index})")) == columns
    )


def _parse_shard_date(path: Path):
    import re
    from datetime import date
    match = re.search(r"_(\d{4})_(\d{2})_(\d{2})$", path.stem)
    if not match:
        return None
    try:
        return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def _read_exact_shard_floors(
    connection: sqlite3.Connection, *, path_name: str, source: str, timeframe: str, tables: set[str] | None = None,
) -> tuple[int, int]:
    if tables is None:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    sequence = receive = 0
    if "data_catalog" in tables:
        sequence_started = monotonic()
        instrument_not_null = any(
            row[1] == "instrument" and row[3] for row in connection.execute("PRAGMA table_info(data_catalog)")
        )
        if _complete_index(
            connection, "data_catalog", _FAST_SEQUENCE_INDEX,
            ("source", "timeframe", "sequence"),
        ):
            row = connection.execute(
                f"SELECT COALESCE(MAX(sequence),0) FROM data_catalog INDEXED BY {_FAST_SEQUENCE_INDEX} "
                "WHERE source=? AND timeframe=?",
                (source, timeframe),
            ).fetchone()
            strategy = "source_timeframe_sequence_index"
        elif instrument_not_null and _complete_index(
            connection, "data_catalog", _SEQUENCE_INDEX,
            ("source", "instrument", "timeframe", "sequence"),
        ):
            row = connection.execute(f"""
                WITH RECURSIVE instruments(instrument) AS (
                    SELECT MIN(instrument) FROM data_catalog INDEXED BY {_SEQUENCE_INDEX}
                    WHERE source=?
                    UNION ALL
                    SELECT (SELECT MIN(instrument) FROM data_catalog INDEXED BY {_SEQUENCE_INDEX}
                            WHERE source=? AND instrument > instruments.instrument)
                    FROM instruments WHERE instrument IS NOT NULL
                )
                SELECT COALESCE(MAX((SELECT MAX(sequence)
                    FROM data_catalog INDEXED BY {_SEQUENCE_INDEX}
                    WHERE source=? AND instrument=instruments.instrument AND timeframe=?)), 0)
                FROM instruments WHERE instrument IS NOT NULL
                """, (source, source, source, timeframe)).fetchone()
            strategy = "per_instrument_index"
        else:
            row = connection.execute(
                "SELECT COALESCE(MAX(sequence),0) FROM data_catalog WHERE source=? AND timeframe=?",
                (source, timeframe),
            ).fetchone()
            strategy = "exact_aggregate_fallback"
        sequence = int(row[0] or 0)
        _LOG.warning(
            "Recorder startup: sequence floor from %s in %.3fs (sequence=%s, strategy=%s)",
            path_name, monotonic() - sequence_started, sequence, strategy,
        )
    if "callback_observation_identity" in tables:
        receive_started = monotonic()
        indexed = has_receive_floor_index(connection)
        if indexed:
            hint = f" INDEXED BY {RECEIVE_FLOOR_INDEX}"
        elif _complete_index(connection, "callback_observation_identity", _RECEIVE_INDEX,
                              ("source", "instrument", "timeframe", "timestamp_ns", "receive_identity_ns")):
            hint = f" INDEXED BY {_RECEIVE_INDEX}"
        else:
            hint = ""
        if not indexed:
            _LOG.warning("Recorder startup: %s lacks receive-floor index; exact legacy scan; "
                         "offline index provisioning recommended", path_name)
        receive = int(connection.execute(
            "SELECT COALESCE(MAX(receive_identity_ns),0) FROM callback_observation_identity" + hint
        ).fetchone()[0] or 0)
        _LOG.warning("Recorder startup: receive floor from %s in %.3fs (indexed=%s)",
                     path_name, monotonic() - receive_started, indexed)
    return sequence, receive


def read_shard_watermarks(path: Path, *, source: str, timeframe: str) -> tuple[int, int]:
    """Return exact maxima, fail closed on corrupt/unreadable historical data."""
    started = monotonic()
    _LOG.warning("Recorder startup: reading allocator floors from %s", path.name)
    connection = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2.0)
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        sequence, receive = _read_exact_shard_floors(
            connection, path_name=path.name, source=source, timeframe=timeframe, tables=tables,
        )
        if "recorder_committed_checkpoints" in tables:
            from .recorder_committed_checkpoint import read_committed_checkpoint
            checkpoint = read_committed_checkpoint(
                connection, source=source, timeframe=timeframe,
            )
            if checkpoint is not None:
                checkpoint_sequence, checkpoint_receive = checkpoint
                if checkpoint_sequence > sequence or checkpoint_receive > receive:
                    raise ValueError(
                        f"committed checkpoint exceeds exact durable floors in {path.name}"
                    )
                _LOG.warning(
                    "Recorder startup: checkpoint from %s sequence=%s receive=%s "
                    "verified_against_exact_floors=True skip_historical_scan=False",
                    path.name, checkpoint_sequence, checkpoint_receive,
                )
        _LOG.warning("Recorder startup: allocator floors read from %s in %.3fs", path.name, monotonic() - started)
        return sequence, receive
    finally:
        connection.close()


def read_incremental_shard_watermarks(
    paths: list[Path], *, source: str, timeframe: str, coordinator=None, today_date=None,
) -> dict[str, object]:
    """Incremental restart watermark reader using verified durable checkpoints.

    - Already-verified unmodified historical shards (date < today_date, no WAL)
      are skipped via stat + stream/schema/shard identity verification.
    - Active or modified shards with valid stream-bound committed checkpoints
      are read in O(1) without scanning data_catalog or callback_observation_identity.
    - Any missing, stale, or corrupt checkpoint fails closed to exact scan and
      records an explicit DEGRADED_FALLBACK status.
    """
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from .recorder_committed_checkpoint import (
        CHECKPOINT_SCHEMA_VERSION,
        read_committed_checkpoint_record,
    )

    if today_date is None:
        today_date = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    started = monotonic()
    baseline: dict[Path, int] = {}
    receive_maximum = 0
    skipped_historical: list[str] = []
    checkpoint_fast_path: list[str] = []
    fallback_shards: dict[str, str] = {}
    reserved = (
        coordinator.latest_reserved_sequence(source=source, timeframe=timeframe)
        if coordinator is not None else 0
    )
    stream_id = str(getattr(coordinator, "stream_identity", "") or "")

    for raw_path in paths:
        path = raw_path.resolve()
        if path in baseline:
            continue
        shard_date = _parse_shard_date(path)
        is_historical = shard_date is not None and shard_date < today_date
        wal_path = Path(str(path) + "-wal")
        has_wal = wal_path.exists() and wal_path.stat().st_size > 0
        st = path.stat()

        # 1. Fast path for unmodified, already-verified historical shards.
        if coordinator is not None and is_historical and not has_wal and stream_id:
            verified = coordinator.get_verified_shard_checkpoint(
                shard_name=path.name, source=source, timeframe=timeframe,
            )
            if (
                verified is not None
                and verified["stream_identity"] == stream_id
                and verified["schema_version"] == CHECKPOINT_SCHEMA_VERSION
                and verified["shard_identity"] == path.name
                and verified["file_dev"] == st.st_dev
                and verified["file_ino"] == st.st_ino
                and verified["file_size"] == st.st_size
                and verified["file_mtime_ns"] == st.st_mtime_ns
                and (verified["committed_sequence"] <= reserved or (reserved == 0 and verified["committed_sequence"] == 0))
            ):
                seq = int(verified["committed_sequence"])
                recv = int(verified["receive_identity_ns"])
                baseline[path] = seq
                receive_maximum = max(receive_maximum, recv)
                skipped_historical.append(path.name)
                continue

        # 2. Open read-only and check shard-local committed checkpoint.
        connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2.0)
        try:
            connection.execute("PRAGMA query_only=ON")
            connection.execute("BEGIN")
            tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            cp = None
            cp_error: str | None = None
            if "recorder_committed_checkpoints" not in tables:
                cp_error = "NO_CHECKPOINT_TABLE"
            else:
                try:
                    cp = read_committed_checkpoint_record(connection, source=source, timeframe=timeframe)
                    if cp is None:
                        cp_error = "NO_CHECKPOINT_ROW"
                    elif coordinator is not None:
                        if not cp.stream_identity or cp.stream_identity != stream_id:
                            cp_error = "STREAM_IDENTITY_MISMATCH"
                        elif cp.schema_version != CHECKPOINT_SCHEMA_VERSION:
                            cp_error = "SCHEMA_VERSION_MISMATCH"
                        elif cp.shard_identity != path.name:
                            cp_error = "SHARD_IDENTITY_MISMATCH"
                        elif cp.committed_sequence > reserved and not (reserved == 0 and cp.committed_sequence == 0):
                            cp_error = "CHECKPOINT_AHEAD_OF_RESERVATION"
                except Exception:
                    cp = None
                    cp_error = "CHECKPOINT_CORRUPT"

            if cp is None and cp_error == "NO_CHECKPOINT_ROW":
                has_events = (
                    "data_catalog" in tables
                    and connection.execute("SELECT 1 FROM data_catalog LIMIT 1").fetchone() is not None
                )
                has_identities = (
                    "callback_observation_identity" in tables
                    and connection.execute("SELECT 1 FROM callback_observation_identity LIMIT 1").fetchone() is not None
                )
                if not has_events and not has_identities:
                    baseline[path] = 0
                    checkpoint_fast_path.append(path.name)
                    continue

            if cp is not None and cp_error is None and coordinator is not None:
                seq = cp.committed_sequence
                recv = cp.receive_identity_ns
                baseline[path] = seq
                receive_maximum = max(receive_maximum, recv)
                checkpoint_fast_path.append(path.name)
                if is_historical and not has_wal:
                    coordinator.record_verified_shard_checkpoint(
                        shard_name=path.name, source=source, timeframe=timeframe,
                        schema_version=CHECKPOINT_SCHEMA_VERSION, shard_identity=path.name,
                        file_dev=st.st_dev, file_ino=st.st_ino, file_size=st.st_size, file_mtime_ns=st.st_mtime_ns,
                        committed_sequence=seq, receive_identity_ns=recv,
                    )
                continue

            # 3. Fail-closed fallback to exact scan.
            exact_seq, exact_recv = _read_exact_shard_floors(
                connection, path_name=path.name, source=source, timeframe=timeframe, tables=tables,
            )
            if cp is not None and (cp.committed_sequence > exact_seq or cp.receive_identity_ns > exact_recv):
                cp_error = "CHECKPOINT_AHEAD_OF_EXACT_FLOOR"
            elif cp is not None and (cp.committed_sequence < exact_seq or cp.receive_identity_ns < exact_recv):
                cp_error = cp_error or "CHECKPOINT_BEHIND_EXACT_FLOOR"
            reason = cp_error or "NO_COORDINATOR"
            fallback_shards[path.name] = reason
            _LOG.warning(
                "Recorder startup: shard %s fell back to exact scan (reason=%s, seq=%s, recv=%s)",
                path.name, reason, exact_seq, exact_recv,
            )
            baseline[path] = exact_seq
            receive_maximum = max(receive_maximum, exact_recv)
            if (
                coordinator is not None
                and is_historical
                and not has_wal
                and reason not in ("CHECKPOINT_CORRUPT", "CHECKPOINT_AHEAD_OF_EXACT_FLOOR", "CHECKPOINT_AHEAD_OF_RESERVATION")
            ):
                coordinator.record_verified_shard_checkpoint(
                    shard_name=path.name, source=source, timeframe=timeframe,
                    schema_version=CHECKPOINT_SCHEMA_VERSION, shard_identity=path.name,
                    file_dev=st.st_dev, file_ino=st.st_ino, file_size=st.st_size, file_mtime_ns=st.st_mtime_ns,
                    committed_sequence=exact_seq, receive_identity_ns=exact_recv,
                )
        finally:
            connection.close()

    status = "DEGRADED_FALLBACK" if fallback_shards else "VERIFIED_INCREMENTAL"
    elapsed = monotonic() - started
    _LOG.warning(
        "Recorder startup: incremental watermarks status=%s total_shards=%s skipped_historical=%s "
        "checkpoint_fast_path=%s fallback=%s elapsed=%.3fs",
        status, len(baseline), len(skipped_historical), len(checkpoint_fast_path),
        len(fallback_shards), elapsed,
    )
    return {
        "baseline": baseline,
        "receive_maximum": receive_maximum,
        "checkpoint_status": status,
        "skipped_historical_shards": tuple(skipped_historical),
        "checkpoint_fast_path_shards": tuple(checkpoint_fast_path),
        "fallback_shards": fallback_shards,
        "elapsed_seconds": round(elapsed, 6),
    }


def migrate_shard_checkpoint_offline(
    path: Path, *, source: str, timeframe: str, stream_identity: str,
    provision_indexes: bool = True,
) -> dict[str, int | str | bool]:
    """Explicit, safe offline maintenance to provision indexes and backfill verified checkpoints."""
    from .recorder_committed_checkpoint import (
        CHECKPOINT_SCHEMA_VERSION,
        advance_committed_checkpoint,
        ensure_committed_checkpoint_table,
    )

    if not stream_identity or not stream_identity.strip():
        raise ValueError("stream_identity is required for offline checkpoint migration")
    resolved = Path(path).resolve()
    connection = sqlite3.connect(str(resolved), timeout=10.0)
    try:
        connection.execute("PRAGMA busy_timeout=10000")
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        indexes_provisioned: list[str] = []
        if provision_indexes:
            if "data_catalog" in tables and not _complete_index(
                connection, "data_catalog", _FAST_SEQUENCE_INDEX, ("source", "timeframe", "sequence"),
            ):
                connection.execute(FAST_SEQUENCE_INDEX_SQL)
                indexes_provisioned.append(_FAST_SEQUENCE_INDEX)
            if "callback_observation_identity" in tables and not has_receive_floor_index(connection):
                connection.execute(RECEIVE_FLOOR_INDEX_SQL)
                indexes_provisioned.append(RECEIVE_FLOOR_INDEX)
        exact_seq, exact_recv = _read_exact_shard_floors(
            connection, path_name=resolved.name, source=source, timeframe=timeframe, tables=tables,
        )
        ensure_committed_checkpoint_table(connection)
        connection.execute("BEGIN IMMEDIATE")
        advance_committed_checkpoint(
            connection, source=source, timeframe=timeframe,
            committed_sequence=exact_seq, receive_identity_ns=exact_recv,
            stream_identity=stream_identity, schema_version=CHECKPOINT_SCHEMA_VERSION,
            shard_identity=resolved.name,
        )
        connection.commit()
        return {
            "shard": resolved.name,
            "committed_sequence": exact_seq,
            "receive_identity_ns": exact_recv,
            "indexes_provisioned": ",".join(indexes_provisioned),
            "migrated": True,
        }
    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise
    finally:
        connection.close()



def audit_durable_sequence_ledger(
    ledger_path: Path, *, source: str, timeframe: str, exact_shard_maximum: int,
) -> dict[str, int | bool]:
    """Read-only restart checkpoint audit; never use a reservation as commit proof.

    The arrival ledger is durable, but its last_sequence includes reservations
    whose event writes may not have committed. This comparison establishes only
    whether the ledger can safely cover an exact shard floor, not whether old
    shards can be skipped. Missing/corrupt ledgers fail closed.
    """
    if not source.strip() or not timeframe.strip() or type(exact_shard_maximum) is not int or exact_shard_maximum < 0:
        raise ValueError("valid source, timeframe and nonnegative shard maximum required")
    connection = sqlite3.connect(ledger_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2.0)
    try:
        connection.execute("PRAGMA query_only=ON")
        row = connection.execute(
            "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
            (source, timeframe),
        ).fetchone()
        reserved = int(row[0]) if row is not None else 0
        if reserved < 0:
            raise ValueError("negative durable reservation watermark")
        return {
            "reserved_sequence": reserved,
            "exact_shard_maximum": exact_shard_maximum,
            "covers_committed_floor": reserved >= exact_shard_maximum,
            "proves_committed_prefix": False,
        }
    finally:
        connection.close()


def inspect_restart_checkpoint(
    ledger_path: Path, *, source: str, timeframe: str,
    exact_shard_maximum: int, committed_checkpoint: int | None = None,
) -> dict[str, int | bool | str]:
    """Fail-closed restart decision for a future verified checkpoint migration.

    A durable reservation floor is not a committed-prefix certificate. Until
    the checkpoint is proven by the same durable write protocol as journal
    commits, the caller must continue the exact startup reconciliation.
    This function never authorizes skipping historical shards.
    """
    ledger = audit_durable_sequence_ledger(
        ledger_path, source=source, timeframe=timeframe,
        exact_shard_maximum=exact_shard_maximum,
    )
    if committed_checkpoint is not None and (
        type(committed_checkpoint) is not int or committed_checkpoint < 0
    ):
        raise ValueError("committed checkpoint must be a nonnegative integer")
    reserved = int(ledger["reserved_sequence"])
    if committed_checkpoint is None:
        reason = "NO_VERIFIED_COMMITTED_CHECKPOINT"
    elif committed_checkpoint > reserved:
        reason = "CHECKPOINT_EXCEEDS_DURABLE_RESERVATION"
    elif committed_checkpoint > exact_shard_maximum:
        reason = "CHECKPOINT_EXCEEDS_EXACT_SHARD_FLOOR"
    elif committed_checkpoint < exact_shard_maximum:
        reason = "CHECKPOINT_BEHIND_EXACT_SHARD_FLOOR"
    else:
        reason = "CHECKPOINT_MATCHES_FLOOR_BUT_COMMIT_PROOF_REQUIRED"
    return {
        **ledger,
        "checkpoint": committed_checkpoint if committed_checkpoint is not None else 0,
        "skip_historical_scan": False,
        "reason": reason,
    }
