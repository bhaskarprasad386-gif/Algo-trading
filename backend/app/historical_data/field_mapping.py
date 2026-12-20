"""Lossless historical field projection; never compute or infer a market value."""
from functools import lru_cache

FIELD_PROVENANCE_KEY = "_field_provenance"

# Observed on archived shared-index journal quotes. Raw names intentionally
# preserve broker units. Prices/time units are never silently converted.
RAW_ALIASES = {
    "raw_total_buy_quantity": "payload.total_buy_quantity",
    "raw_total_sell_quantity": "payload.total_sell_quantity",
    "raw_best_5_buy_data": "payload.best_5_buy_data",
    "raw_best_5_sell_data": "payload.best_5_sell_data",
    "raw_last_traded_quantity": "payload.last_traded_quantity",
    "raw_last_traded_timestamp": "payload.last_traded_timestamp",
    "raw_average_traded_price": "payload.average_traded_price",
    "raw_open_interest_change_percentage": "payload.open_interest_change_percentage",
}


@lru_cache(maxsize=256)
def _parts(field):
    return tuple(RAW_ALIASES.get(field, field).split("."))


def resolve_field(obj, field):
    """Return (value, source path or None). Null remains null; absent remains absent.

    Exact top-level fields take precedence for backward compatibility.
    Dotted fields support nested dictionaries, not computation or array indexing.
    IV is intentionally not mapped to model IV, option premium or other proxies.
    """
    if not isinstance(obj, dict):
        raise ValueError("journal payload must be a JSON object")
    if field in obj:
        return obj[field], field
    parts = _parts(field)
    if len(parts) == 1:
        return None, None
    value = obj
    for part in parts:
        if not isinstance(value, dict) or part not in value:
            return None, None
        value = value[part]
    return value, ".".join(parts)


def provenance(value, path):
    return {"status": "MISSING" if path is None else "NULL" if value is None else "PRESENT",
            "source": path}
