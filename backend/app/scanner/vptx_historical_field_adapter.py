"""Explicit historical field mapping for offline VPT-X research.

No guessed column aliases, synthetic OI, data downloads, or automatic replay.
Mappings must be supplied by a caller after inspecting a verified archive.
"""
from __future__ import annotations

from math import isfinite

SPOT_FIELDS = ("source_timestamp_ns", "session_date", "underlying",
               "price", "buy_volume", "sell_volume", "volume_delta")
FUTURES_FIELDS = ("source_timestamp_ns", "session_date", "underlying",
                  "contract_id", "futures_price", "spot_price", "futures_oi")
NUMERIC_FIELDS = frozenset(("price", "buy_volume", "sell_volume",
                            "volume_delta", "futures_price", "spot_price",
                            "futures_oi"))


def map_historical_rows(rows, *, kind, columns, max_observations=1200):
    """Normalize verified archive rows with an explicit 1:1 column contract.

    Fail closed for missing columns, invalid values, mixed instruments or
    timestamps. The result is diagnostic data, not a trading signal.
    """
    if kind not in ("spot", "futures"):
        raise ValueError("kind must be spot or futures")
    if not isinstance(max_observations, int) or isinstance(max_observations, bool) or max_observations < 2:
        raise ValueError("max_observations must be >= 2")
    required = SPOT_FIELDS if kind == "spot" else FUTURES_FIELDS
    if not isinstance(columns, dict) or set(columns) != set(required):
        raise ValueError("mapping must explicitly name every required field")
    if any(not isinstance(v, str) or not v.strip() for v in columns.values()):
        raise ValueError("mapping source names must be nonempty strings")
    if len(set(columns.values())) != len(columns):
        raise ValueError("source columns must be unique")
    result = {"status": "INSUFFICIENT_DATA", "actionable": False,
              "source": "EXPLICIT_VERIFIED_ARCHIVE_FIELD_MAPPING", "kind": kind}
    from collections import deque
    sample = list(deque(rows, maxlen=max_observations))
    if len(sample) < 2:
        return {**result, "reason": "TWO_ROWS_REQUIRED", "rows": []}
    normalized = []
    previous_ts = None
    identity = None
    for row in sample:
        if not isinstance(row, dict) or any(key not in row for key in columns.values()):
            return {**result, "reason": "ARCHIVE_COLUMNS_MISSING", "rows": []}
        item = {key: row[src] for key, src in columns.items()}
        if any(item[key] is None for key in required):
            return {**result, "reason": "NULL_REQUIRED_FIELD", "rows": []}
        try:
            ts = int(item["source_timestamp_ns"])
            if ts <= 0 or str(item["source_timestamp_ns"]).strip() != str(ts):
                raise ValueError("timestamp is not an exact integer")
            for key in NUMERIC_FIELDS.intersection(required):
                value = float(item[key])
                if not isfinite(value) or (key != "volume_delta" and value < 0):
                    raise ValueError("invalid numeric value")
                if key in ("price", "futures_price", "spot_price") and value <= 0:
                    raise ValueError("invalid price")
                if key == "volume_delta" and value < 0:
                    raise ValueError("invalid volume")
                item[key] = value
        except (TypeError, ValueError, OverflowError):
            return {**result, "reason": "INVALID_NUMERIC_OR_TIMESTAMP", "rows": []}
        if previous_ts is not None and ts <= previous_ts:
            return {**result, "reason": "NONMONOTONIC_SOURCE_TIME", "rows": []}
        previous_ts = ts
        item["source_timestamp_ns"] = ts
        if not item["underlying"] or not item["session_date"] or (kind == "futures" and not item["contract_id"]):
            return {**result, "reason": "IDENTITY_MISSING", "rows": []}
        current_identity = (item["underlying"], item["session_date"],
                            item.get("contract_id"))
        if identity is not None and identity != current_identity:
            return {**result, "reason": "MIXED_INSTRUMENT_OR_SESSION", "rows": []}
        identity = current_identity
        normalized.append(item)
    return {**result, "status": "OBSERVED", "reason": None,
            "observations": len(normalized), "rows": normalized}
