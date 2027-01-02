"""Shared offline evaluator-input decoder; no strategy or database imports."""
from datetime import date
from math import isfinite
from types import SimpleNamespace

POLICY = {"NIFTY": (50.0, 55.0, 15.0, 5.0),
          "BANKNIFTY": (100.0, 110.0, 30.0, 10.0)}

# Mirrors the immutable production OptionObservation constructor. Actual replay
# passes that constructor, while inventory uses a dependency-free record. CI
# checks exact field/default parity against the real model.
REQUIRED_OPTION_FIELDS = frozenset((
    "token", "underlying", "expiry", "strike", "option_type",
    "source_timestamp_ns", "sampled_at_ns", "spot_timestamp_ns", "spot_price",
    "iv", "iv_input", "bid", "ask", "ltp", "oi", "oi_timestamp_ns", "volume",
))
OPTION_DEFAULTS = {"iv_source": None, "iv_timestamp_ns": None}


def offline_observation(**raw):
    keys = set(raw)
    if not REQUIRED_OPTION_FIELDS <= keys or keys - REQUIRED_OPTION_FIELDS - OPTION_DEFAULTS.keys():
        raise ValueError("invalid option observation fields")
    return SimpleNamespace(**(OPTION_DEFAULTS | raw))


def _stamp(value, ceiling):
    return type(value) is int and 0 < value <= ceiling


def _positive(value):
    return type(value) in (int, float) and isfinite(value) and value > 0


def decode_frame(frame, observation_factory=offline_observation):
    if not isinstance(frame, dict):
        raise ValueError("frame must be an object")
    symbol, expiry, now_ns = frame["underlying"], frame["expiry"], frame["now_ns"]
    if symbol not in POLICY or not _stamp(now_ns, 2**63-1):
        raise ValueError("invalid underlying or evaluation timestamp")
    if date.fromisoformat(expiry).isoformat() != expiry:
        raise ValueError("invalid expiry")
    if "evaluation_policy" in frame:
        keys = ("strike_step", "max_consolidation_points", "wall_tolerance_points",
                "spot_sync_tolerance_points")
        expected = dict(zip(keys, POLICY[symbol]))
        captured = frame["evaluation_policy"]
        if (not isinstance(captured, dict) or set(captured) != set(expected)
                or any(type(captured[k]) not in (int,float) or captured[k] != v
                       for k,v in expected.items())):
            raise ValueError("captured evaluation policy differs from replay policy")
    status = frame["status"]
    if not isinstance(status, str) or not status:
        raise ValueError("invalid sampler status")
    raw_spot = frame["spot"]
    spot = None
    if raw_spot is not None:
        if not _positive(raw_spot["price"]) or not _stamp(raw_spot["timestamp_ns"], now_ns):
            raise ValueError("invalid spot evidence")
        spot = SimpleNamespace(price=raw_spot["price"], timestamp_ns=raw_spot["timestamp_ns"])
    raw_rows = frame["live_samples"]
    if not isinstance(raw_rows, list) or len(raw_rows) > (26 if symbol == "NIFTY" else 22):
        raise ValueError("invalid live frame size")
    if status not in {"LIVE", "LAST_KNOWN"} and raw_rows:
        raise ValueError("non-live frame contains live samples")
    rows, tokens, legs = [], set(), set()
    for raw in raw_rows:
        row = observation_factory(**raw)
        leg = (row.strike, row.option_type)
        if (not isinstance(row.token, str) or not row.token or row.token in tokens
                or leg in legs or row.underlying != symbol or row.expiry != expiry
                or row.option_type not in {"CE","PE"} or not _positive(row.strike)
                or not _stamp(row.source_timestamp_ns, now_ns)
                or not _stamp(row.sampled_at_ns, now_ns)
                or not _stamp(row.spot_timestamp_ns, now_ns)
                or max(row.source_timestamp_ns,row.spot_timestamp_ns) > row.sampled_at_ns
                or not _positive(row.spot_price)):
            raise ValueError("invalid or ambiguous option frame identity")
        if row.iv_input is not None and row.iv_input != "BROKER_NATIVE":
            raise ValueError("replay requires broker-native IV, not display/model/legacy IV")
        if row.iv_timestamp_ns is not None and not _stamp(row.iv_timestamp_ns,row.sampled_at_ns):
            raise ValueError("future or invalid IV capture")
        if row.oi_timestamp_ns is not None and not _stamp(row.oi_timestamp_ns,row.sampled_at_ns):
            raise ValueError("future or invalid OI capture")
        tokens.add(row.token)
        legs.add(leg)
        rows.append(row)
    return symbol, expiry, now_ns, status, spot, tuple(rows)


