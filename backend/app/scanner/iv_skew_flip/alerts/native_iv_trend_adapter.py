"""Adapter from existing IV option observations to research-only paired trend.

Does not mutate live evaluation, candidates, durable store, or Telegram outbox.
"""
from __future__ import annotations
from .gradual_iv import IVPoint
from .paired_iv import observe_paired_iv
from ..iv_provenance import valid_native_iv

def paired_trend_from_observations(ce_rows, pe_rows, *, now_ns: int,
                                   session: str, expiry: str, underlying: str | None = None):
    """Only distinct, consistent native IV captures are eligible."""
    def points(rows):
        by_timestamp = {}
        identity = None
        for row in rows:
            if (row.expiry != expiry or row.iv_input != "BROKER_NATIVE"
                    or not valid_native_iv(row.iv, row.iv_source,
                                           row.iv_timestamp_ns, now_ns)):
                return None
            key = (row.token, row.expiry)
            if identity is None:
                identity = key
            if key != identity:
                return None
            timestamp = row.iv_timestamp_ns
            if timestamp in by_timestamp and by_timestamp[timestamp].iv != float(row.iv):
                return None
            by_timestamp[timestamp] = IVPoint(timestamp, float(row.iv),
                                              str(row.token), expiry, session)
        return tuple(by_timestamp[k] for k in sorted(by_timestamp))
    if not ce_rows or not pe_rows:
        return {"authorization": "OBSERVATION_ONLY", "status": "MISSING_LEG"}
    if any(row.option_type != "CE" for row in ce_rows) or any(row.option_type != "PE" for row in pe_rows):
        return {"authorization": "OBSERVATION_ONLY", "status": "INVALID_LEG_SIDE"}
    if any(row.strike != ce_rows[0].strike for row in ce_rows) or any(
            row.strike != pe_rows[0].strike for row in pe_rows) or ce_rows[0].strike != pe_rows[0].strike:
        return {"authorization": "OBSERVATION_ONLY", "status": "PAIR_STRIKE_MISMATCH"}
    # Normalized observations may omit underlying; require the trusted
    # sampler context explicitly and reject any conflicting row identity.
    if underlying not in ("NIFTY", "BANKNIFTY"):
        return {"authorization": "OBSERVATION_ONLY",
                "status": "PAIR_UNDERLYING_MISSING"}
    underlyings = [getattr(row, "underlying", None)
                   for row in (*ce_rows, *pe_rows)]
    if any(name is not None and name != underlying for name in underlyings):
        return {"authorization": "OBSERVATION_ONLY",
                "status": "PAIR_UNDERLYING_MISMATCH"}
    # A broker contract token identifies one option side. A CE/PE pair
    # sharing the same token is corrupted identity, never valid evidence.
    if str(ce_rows[0].token) == str(pe_rows[0].token):
        return {"authorization": "OBSERVATION_ONLY",
                "status": "PAIR_TOKEN_COLLISION"}
    ce, pe = points(ce_rows), points(pe_rows)
    if ce is None or pe is None:
        return {"authorization": "OBSERVATION_ONLY", "status": "INVALID_NATIVE_IV_PROVENANCE"}
    return observe_paired_iv(ce, pe, now_ns=now_ns)
