"""Bounded detached quote-window component codec, not a full runner restore.

Decode into a separate component; no active runner is mutated. Only the
latest-available candidate configuration is supported. Lifecycle, pressure,
signal store and last result are separate state contracts.
"""
from collections import deque
from copy import deepcopy
from dataclasses import asdict, fields
from math import isfinite

from .early_impulse_signal_runner import EarlyImpulseLiveRunner, MAX_HISTORY
from .early_impulse_synchronized_snapshot import TimedQuote
from .early_impulse_futures_intelligence import BasisCache

CONTRACT = "impulse-window-state-v1"
MAX_INT = 10**19-1
QUOTE_FIELDS = {f.name for f in fields(TimedQuote)}
OPTION_FIELDS = set("key symbol underlying strike expiry expiry_type option_type ltp bid ask bid_qty ask_qty volume oi received_at_monotonic_ns exchange_timestamp_ns feed_epoch consumer_generation volume_delta oi_delta".split())


def _dict(value, keys):
    if type(value) is not dict or set(value)!=set(keys):
        raise ValueError("invalid window state fields")
    return value


def _int(value, low=0, optional=False):
    if optional and value is None:
        return None
    if type(value) is not int or not low<=value<=MAX_INT:
        raise ValueError("invalid window integer")
    return value


def _number(value, optional=False, positive=False):
    if optional and value is None:
        return None
    if (type(value) not in (float,int) or not isfinite(value)
            or abs(value)>MAX_INT or (positive and value<=0)):
        raise ValueError("invalid window number")
    return value


def _quote(raw,key,mono):
    _dict(raw,QUOTE_FIELDS)
    if raw["instrument"]!=key or _int(raw["timestamp_ns"],1)>mono:
        raise ValueError("quote identity or receive watermark mismatch")
    _number(raw["price"],positive=True)
    for name in ("bid","ask","bid_qty","ask_qty","volume_delta"):
        _number(raw[name],optional=True)
    for name in ("cumulative_volume","exchange_timestamp_ns","volume_segment"):
        _int(raw[name],optional=True)
    if raw["cumulative_volume"] is not None and not raw["volume_segment"]:
        raise ValueError("volume segment missing")
    return TimedQuote(**raw)


def _basis_key(history,roles):
    by_role={role:key for key,role in roles.items()}
    f,s=history.get(by_role["future"]),history.get(by_role["spot"])
    return (len(f),f[0],f[-1],len(s),s[0],s[-1]) if f and s else None


def export_window_state(runner):
    with runner._lock:
        if not (runner._latest_available and runner._elapsed_time_windows
                and runner._futures_intelligence and runner._feature_worker is None
                and runner._enabled and runner._feed_ready):
            raise ValueError("unsupported window configuration")
        key=_basis_key(runner._history,runner._roles)
        return {"contract":CONTRACT,"roles":list(runner._roles.items()),
                "epoch":runner._epoch,"generation":runner._consumer_generation,
                "underlying":runner._option_underlying,"selection":deepcopy(runner._option_pair_selection),
                "history":{k:[asdict(q) for q in rows] for k,rows in runner._history.items()},
                "aligned":[{k:asdict(q) for k,q in row.items()} for row in runner._aligned_history],
                "last_volume":dict(runner._last_volume),"segments":dict(runner._volume_segment),
                "received":dict(runner._last_received_ns),"last_eval":runner._last_eval_ns,
                "evaluations":runner._evaluations,"aligned_evaluations":runner._aligned_evaluations,
                "basis_computations":runner._basis_cache.computations,
                "basis_current":key is not None and key==runner._basis_cache.key,
                "options":deepcopy(runner._option_quotes),
                "option_reasons":dict(runner._option_invalidation_reasons)}


def decode_window_state(state, *, setup, mono, wall):
    """Build a validated detached component using caller-pinned identity/clocks.

    A stale basis cache is intentionally discarded: append/evict-only
    immutable histories cannot return to an earlier endpoint key.
    """
    _dict(state,("contract","roles","epoch","generation","underlying","selection","history",
                 "aligned","last_volume","segments","received","last_eval","evaluations",
                 "aligned_evaluations","basis_computations","basis_current","options","option_reasons"))
    _int(mono,1)
    _int(wall,1)
    roles=setup["roles"]
    if (state["contract"]!=CONTRACT or len(roles)!=3 or set(roles.values())!={"spot","future","cross"}
            or state["roles"] not in (list(roles.items()),[list(x) for x in roles.items()])
            or _int(state["epoch"])!=setup["epoch"]
            or _int(state["generation"],1)!=setup["generation"]
            or state["underlying"]!=setup["underlying"]):
        raise ValueError("window identity mismatch")
    validator=EarlyImpulseLiveRunner(elapsed_time_windows=True,latest_available=True,
        futures_intelligence=True,monotonic_clock=lambda:mono,wall_clock=lambda:wall)
    validator.configure_roles(roles)
    validator.set_option_underlying(setup["underlying"])
    validator.set_option_pair_selection(setup.get("selection"))
    if state["selection"]!=validator._option_pair_selection:
        raise ValueError("window option selection mismatch")
    validator.on_session("LIVE",setup["epoch"],True,True)
    validator.set_consumer_generation(setup["generation"])
    validator.enable()
    raw=state["history"]
    if type(raw) is not dict or not set(raw)<=set(roles):
        raise ValueError("invalid history roles")
    history={}
    for key,rows in raw.items():
        if type(rows) is not list or not 1<=len(rows)<=MAX_HISTORY:
            raise ValueError("history capacity exceeded")
        quotes=[_quote(q,key,mono) for q in rows]
        if any(b.timestamp_ns<=a.timestamp_ns for a,b in zip(quotes,quotes[1:])):
            raise ValueError("history receive order violated")
        history[key]=deque(quotes,maxlen=MAX_HISTORY)
    received={k:_int(v,1) for k,v in _dict(state["received"],history).items()}
    if received!={k:rows[-1].timestamp_ns for k,rows in history.items()}:
        raise ValueError("receive watermark mismatch")
    volume={k:rows[-1].cumulative_volume for k,rows in history.items()
            if rows[-1].cumulative_volume is not None}
    if {k:_int(v) for k,v in _dict(state["last_volume"],volume).items()}!=volume:
        raise ValueError("volume watermark mismatch")
    segments=state["segments"]
    if type(segments) is not dict or not set(segments)<=set(history):
        raise ValueError("invalid segment keys")
    segments={k:_int(v,1) for k,v in segments.items()}
    for key,rows in history.items():
        seen=[q.volume_segment for q in rows if q.volume_segment is not None]
        if (any(b<a for a,b in zip(seen,seen[1:]))
                or (seen and segments.get(key)!=seen[-1])
                or (key in volume and segments.get(key)!=rows[-1].volume_segment)):
            raise ValueError("volume segment mismatch")
    raw=state["aligned"]
    if type(raw) is not list or len(raw)>MAX_HISTORY:
        raise ValueError("aligned capacity exceeded")
    aligned=deque(maxlen=MAX_HISTORY)
    signature=None
    for row in raw:
        frame={k:_quote(v,k,mono) for k,v in _dict(row,roles).items()}
        new=tuple((k,frame[k].timestamp_ns) for k in roles)
        if (any(k not in history or q.timestamp_ns>received[k] for k,q in frame.items())
                or (signature is not None and (new==signature or any(
                    n[1]<old[1] for n,old in zip(new,signature))))):
            raise ValueError("aligned frame chronology mismatch")
        # If still retained in the core history, the aligned observation
        # must equal its immutable source quote.
        for k,q in frame.items():
            if q.timestamp_ns>=history[k][0].timestamp_ns and q not in history[k]:
                raise ValueError("aligned frame differs from source history")
        aligned.append(frame)
        signature=new
    last_eval=_int(state["last_eval"])
    evaluations=_int(state["evaluations"])
    aligned_evaluations=_int(state["aligned_evaluations"])
    # Option refreshes can advance last_eval and aligned evaluations without
    # adding core ticks. Invalidated option rows need not retain that clock.
    if (not max(received.values(),default=0)<=last_eval<=mono
            or evaluations<sum(len(rows) for rows in history.values())):
        raise ValueError("window evaluation watermark mismatch")
    basis=BasisCache()
    computations=_int(state["basis_computations"])
    if type(state["basis_current"]) is not bool:
        raise ValueError("invalid basis cache marker")
    if state["basis_current"]:
        by_role={role:key for key,role in roles.items()}
        if _basis_key(history,roles) is None or computations<1:
            raise ValueError("basis cache source missing")
        basis.evaluate(history[by_role["future"]],history[by_role["spot"]])
    basis.computations=computations
    selection=validator._option_pair_selection
    option_keys={selection["ce_key"],selection["pe_key"]} if selection else set()
    options,reasons=state["options"],state["option_reasons"]
    if (type(options) is not dict or type(reasons) is not dict
            or not set(options)<=option_keys or not set(reasons)<=option_keys
            or any(type(v) is not str or not 0<len(v)<=128 for v in reasons.values())):
        raise ValueError("invalid option state keys")
    for key,row in options.items():
        _dict(row,OPTION_FIELDS | (set(row) & {"premium_interval","premium_source_watermark"}))
        if "premium_source_watermark" in row:
            from .early_impulse_structure import source_day
            watermark = _int(row["premium_source_watermark"],1)
            source = _int(row["exchange_timestamp_ns"],1)
            if watermark < source or source_day(watermark)!=source_day(source):
                raise ValueError("invalid option premium watermark")
        if "premium_interval" in row:
            from .early_impulse_option_record import valid_premium_interval
            if not valid_premium_interval(row):
                raise ValueError("invalid option premium interval")
        if (row["key"]!=key or _int(row["received_at_monotonic_ns"],1)>mono
                or type(row["symbol"]) is not str or len(row["symbol"])>256):
            raise ValueError("invalid option state provenance")
        _int(row["exchange_timestamp_ns"],1,optional=True)
        for name in ("volume","oi","volume_delta"):
            _int(row[name],optional=True)
        _number(row["oi_delta"],optional=True)
        if validator.on_option_quote(deepcopy(row),setup["epoch"]) is not True:
            raise ValueError("invalid accepted option quote")
        if validator._option_quotes[key]!=row:
            raise ValueError("noncanonical accepted option quote")
    # Return only data, with no reference to a configured enabled runner.
    return {"history":history,"aligned_history":aligned,"last_alignment_signature":signature,
            "last_volume":volume,"volume_segment":segments,"last_received_ns":received,
            "last_eval_ns":last_eval,"evaluations":evaluations,"aligned_evaluations":aligned_evaluations,
            "basis_cache":basis,"option_quotes":deepcopy(options),
            "option_invalidation_reasons":dict(reasons)}
