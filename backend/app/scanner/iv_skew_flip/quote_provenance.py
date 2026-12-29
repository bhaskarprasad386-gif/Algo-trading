"""Conservative advisory-only proof of same-level raw Angel One depth.

The shared normalizer independently selects prices and quantities; verify that
both normalized values actually describe the same raw level. Never rewrite the
shared quote or infer lot units. Unknown/missing raw payload fails closed.
"""
from collections.abc import Mapping
from math import isfinite


def _positive(value):
    if isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if isfinite(value) and value > 0 else None


def _side_matches(payload, side, price, quantity, scale):
    price, quantity = _positive(price), _positive(quantity)
    if price is None or quantity is None:
        return False
    raw_price = _positive(payload.get(f"{side}_price"))
    if raw_price is not None:
        return raw_price / scale == price and _positive(payload.get(f"{side}_quantity")) == quantity
    for key in (f"best_5_{side}_data", f"best_{side}_data", f"best_{side}", side):
        levels = payload.get(key)
        for level in levels if isinstance(levels, list) else [levels]:
            if not isinstance(level, Mapping):
                continue
            raw_price = next((v for name in ("price", f"{side}_price")
                              if (v := _positive(level.get(name))) is not None), None)
            if raw_price is not None:
                raw_quantity = next((v for name in ("quantity", f"{side}_quantity", "qty")
                                     if (v := _positive(level.get(name))) is not None), None)
                # Do not skip a price-only level and pair with a deeper quantity.
                return raw_price / scale == price and raw_quantity == quantity
    return False


def quote_provenance(row, *, price_scale=100.0):
    """Return two independent proofs; counter units remain unverified."""
    payload = row.get("payload")
    if not isinstance(payload, Mapping):
        return False, False
    scale = _positive(price_scale)
    depth = bool(scale is not None and
                 _side_matches(payload, "buy", row.get("bid"), row.get("bid_qty"), scale) and
                 _side_matches(payload, "sell", row.get("ask"), row.get("ask_qty"), scale))
    raw, normalized = payload.get("volume_trade_for_the_day"), row.get("volume")
    # Only the explicit day-counter field proves cumulative semantics. Reject
    # boolean, fractional, generic and ambiguous aliases; no currency inference.
    volume = (type(raw) is int and type(normalized) is int
              and 0 <= raw <= 2**53 and raw == normalized)
    return depth, volume
