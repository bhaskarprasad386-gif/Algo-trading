"""Idempotent destination adapter for the opt-in IV spool worker.

Only exchange-observation fields accepted by IVOptionObservation are written.
A successful return means the destination transaction committed. The source
spool remains responsible for its own subsequent acknowledgement.
"""
from __future__ import annotations

from typing import Any, Callable

from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.dialects.postgresql import insert as postgres_insert

from app.models.iv_option_observation import IVOptionObservation


IV_FIELDS = frozenset({
    "token", "underlying", "expiry", "strike", "option_type",
    "source_timestamp_ns", "spot_timestamp_ns", "spot_price",
    "sampled_at_ns", "observation_kind", "iv", "iv_source",
    "iv_timestamp_ns", "oi", "oi_timestamp_ns", "bid", "ask",
    "ltp", "mark", "volume",
    "native_iv_capture_digest",
    "iv_change_since_prev",
    "iv_interval_seconds",
})
REQUIRED = frozenset({
    "token", "underlying", "expiry", "strike", "option_type",
    "source_timestamp_ns", "spot_timestamp_ns", "sampled_at_ns",
})


def commit_iv_spool_batch(
    session_factory: Callable[[], Any],
    batch: list[dict[str, Any]],
) -> None:
    """Insert by token/source time, with atomic commit and conflict ignore.

    Only SQLite and PostgreSQL are accepted: a SELECT/INSERT fallback would
    break the idempotency guarantee after a crash between commit and ACK.
    """
    if not batch:
        return
    rows: list[dict[str, Any]] = []
    seen: set[tuple[str, int]] = set()
    for envelope in batch:
        payload = envelope["payload"]
        if not isinstance(payload, dict) or not REQUIRED <= payload.keys():
            raise ValueError("IV_SPOOL_INVALID_PAYLOAD")
        if payload.get("observation_kind", "WS_QUOTE") != "WS_QUOTE":
            raise ValueError("IV_SPOOL_INVALID_OBSERVATION_KIND")
        key = (payload["token"], payload["source_timestamp_ns"])
        if not isinstance(key[0], str) or not key[0] or type(key[1]) is not int or key[1] <= 0:
            raise ValueError("IV_SPOOL_INVALID_IDENTITY")
        if envelope["identity"] != f"{key[0]}:{key[1]}":
            raise ValueError("IV_SPOOL_IDENTITY_MISMATCH")
        if key in seen:
            continue
        seen.add(key)
        row = {k: v for k, v in payload.items() if k in IV_FIELDS}
        row["observation_kind"] = "WS_QUOTE"
        row["iv_source"] = row.get("iv_source") or "DISABLED"
        rows.append(row)

    session = session_factory()
    try:
        dialect = session.get_bind().dialect.name
        if dialect == "sqlite":
            insert = sqlite_insert
        elif dialect == "postgresql":
            insert = postgres_insert
        else:
            raise RuntimeError("IV_SPOOL_UNSUPPORTED_DIALECT")
        statement = insert(IVOptionObservation).on_conflict_do_nothing(
            index_elements=["token", "source_timestamp_ns"],
        )
        session.execute(statement, rows)
        session.commit()
    except BaseException:
        session.rollback()
        raise
    finally:
        session.close()
