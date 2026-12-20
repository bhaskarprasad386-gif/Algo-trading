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



def map_journal_research_row(row, *, expected_instrument, expected_underlying,
                             expected_kind, session_date, session_start_ns,
                             session_end_ns, as_of_ns):
    """Normalize ONE caller-verified journal-v1 tick (not a replay runner).

    Verified 18-Dec journal-v1 schema stores fields inside payload_json.
    The caller must verify the archive and supply exact instrument/session
    bounds. Preserve both event and availability time; never treat cumulative
    volume as per-tick aggression. Do not collapse repeated source timestamps.
    """
    import json
    if expected_kind not in ("index", "future") or expected_underlying not in ("NIFTY", "BANKNIFTY"):
        raise ValueError("unsupported VPT-X instrument")
    if not isinstance(expected_instrument, str) or not expected_instrument or not session_date:
        raise ValueError("explicit instrument/session required")
    if any(type(v) is not int or v <= 0 for v in (session_start_ns, session_end_ns, as_of_ns)) or session_start_ns >= session_end_ns:
        raise ValueError("invalid session or observation frontier")
    if not isinstance(row, dict) or row.get("source") != "shared-index-runner" or row.get("timeframe") != "tick" or row.get("instrument") != expected_instrument:
        raise ValueError("journal source/instrument mismatch")
    try:
        payload = json.loads(row["payload_json"])
    except (KeyError, ValueError, TypeError) as exc:
        raise ValueError("invalid journal payload") from exc
    if not isinstance(payload, dict) or payload.get("underlying") != expected_underlying or payload.get("instrument_type") != expected_kind:
        raise ValueError("journal payload identity mismatch")
    instrument = ':'.join(str(payload.get(k, '')) for k in ("exchange", "segment", "token"))
    if instrument != expected_instrument:
        raise ValueError("journal token identity mismatch")
    event = row.get("timestamp_ns")
    exchange_time = payload.get("exchange_timestamp_ns")
    clocks = (event, exchange_time, payload.get("timestamp_ns"), row.get("ingested_at_ns"),
              payload.get("journal_received_at_ns"), payload.get("received_at_wall_ns"))
    if any(type(v) is not int or v <= 0 for v in clocks) or event != payload["timestamp_ns"]:
        raise ValueError("invalid journal event or receipt timestamps")
    available = max(clocks[3:])
    if not session_start_ns <= event < session_end_ns or not session_start_ns <= exchange_time < session_end_ns:
        raise ValueError("outside explicit market session")
    if available < max(event, exchange_time) or available > as_of_ns:
        raise ValueError("tick unavailable at observation frontier")
    def number(key, *, positive=False):
        value = payload.get(key)
        if type(value) not in (int, float) or not isfinite(value) or value < 0 or (positive and value == 0):
            raise ValueError(f"invalid journal field: {key}")
        return value
    result = {"source_timestamp_ns": event, "exchange_timestamp_ns": exchange_time,
              "available_at_ns": available, "session_date": session_date,
              "underlying": expected_underlying, "instrument_id": expected_instrument,
              "price": number("ltp", positive=True), "sequence": row.get("sequence"),
              "aggressor_side_verified": False, "actionable": False}
    if expected_kind == "index":
        # Index volume/OI placeholders are not traded volume or aggressor flow.
        return {**result, "flow_provenance": "SPOT_PRICE_ONLY"}
    symbol, expiry = payload.get("symbol"), payload.get("expiry")
    if not isinstance(symbol, str) or not symbol or expiry is None:
        raise ValueError("futures contract metadata missing")
    bid, ask = number("bid", positive=True), number("ask", positive=True)
    if ask < bid:
        raise ValueError("crossed futures quote")
    return {**result, "contract_id": expected_instrument, "contract_symbol": symbol,
            "contract_expiry": expiry, "futures_price": result["price"],
            "futures_oi": number("oi"), "cumulative_volume": number("volume"),
            "bid": bid, "ask": ask, "bid_qty": number("bid_qty"), "ask_qty": number("ask_qty"),
            "flow_provenance": "CUMULATIVE_VOLUME_AND_VISIBLE_BOOK_ONLY"}
