"""Detached lifecycle and private signal-store state codecs.

No publish, external alert, order, or active runner mutation on restore.
Private checkpoint input only; validation is not authentication.
"""
from collections import Counter, deque
from copy import deepcopy
import json
from math import isfinite

from .early_impulse_lifecycle import ImpulseLifecycle, POLICY, EXHAUSTION_CONFIRMATIONS
from .early_impulse_signal_store import EarlyImpulseSignalStore
from .early_impulse_confirmation import POLICY as CONFIRMATION_POLICY, is_confirmed

LIFECYCLE_CONTRACT = "impulse-lifecycle-state-v1"
STORE_CONTRACT = "impulse-store-state-v1"
CONFIRMATION_LIFECYCLE_CONTRACT = "impulse-confirmation-lifecycle-state-v1"
CONFIRMATION_STORE_CONTRACT = "impulse-confirmation-store-state-v1"
MAX_INTEGER = 2**63-1
MAX_STORE_BYTES = 4*1024*1024
MAX_DEPTH = 20
REASONS = frozenset(("WAITING_FOR_OBSERVATION","AWAITING_POST_BOUNDARY_OBSERVATION",
    "STRUCTURAL_REARM_REQUIRED","ACTIVE_IMPULSE","EXHAUSTION_CONFIRMING",
    "CANDIDATE_NOT_ELIGIBLE","REFERENCE_MISMATCH","AWAITING_DIRECTION_CONFIRMATION",
    "AWAITING_DISTINCT_SPOT","DIRECTION_CONFIRMATION_RESET",
    "ENTRY_READY","AWAITING_DIRECTIONAL_MOVE"))
KINDS = frozenset(("TARGET_OBSERVED","INVALIDATION_OBSERVED","EXHAUSTION_OBSERVED"))
COUNTERS = ("serial","admitted","suppressed","targets","invalidations","exhaustions","uncertain_terminals","exhaustion_streak")
LIFECYCLE_FIELDS = ("identity","active","terminal","candidate","price","ready","reason",
    "boundary","exhaustion_serial","suppression_reasons","closed_history","warning_episode",*COUNTERS)
GEOMETRY = ("direction","entry","invalidation","target_1","risk","entry_score",
            "observed_mfe_r","observed_mae_r","distinct_price_changes")


def _fields(value,names):
    if type(value) is not dict or set(value)!=set(names):
        raise ValueError("invalid publication state fields")
    return value


def _count(value,high=MAX_INTEGER):
    if type(value) is not int or not 0<=value<=high:
        raise ValueError("invalid publication counter")
    return value


def _number(value, *, positive=False, nonnegative=False):
    if (type(value) not in (float,int) or abs(value)>10**100 or not isfinite(value)
        or (positive and value<=0) or (nonnegative and value<0)):
        raise ValueError("invalid publication number")
    return value


def _bool(value):
    if type(value) is not bool:
        raise ValueError("invalid publication flag")
    return value


def _direction(value):
    if value not in ("BUY","SELL"):
        raise ValueError("invalid publication direction")
    return value


def _text(value):
    if type(value) is not str or not 0<len(value)<=256:
        raise ValueError("invalid publication identity")
    return value


def _geometry(row):
    sign=1 if _direction(row["direction"])=="BUY" else -1
    entry,stop,target,risk=(_number(row[k],positive=True) for k in
                            ("entry","invalidation","target_1","risk"))
    if not sign*(entry-stop)>0 or not sign*(target-entry)>0 or risk!=abs(entry-stop):
        raise ValueError("invalid impulse geometry")
    if row["entry_score"] is not None and not 0<=_number(row["entry_score"])<=100:
        raise ValueError("invalid entry score")
    for k in ("observed_mfe_r","observed_mae_r"):
        _number(row[k],nonnegative=True)
    _count(row["distinct_price_changes"])


def _terminal(row,serial):
    _fields(row,(*GEOMETRY,"kind","exit_reference","extreme","boundary_uncertain",
                 "observed_exit_r","rearmed","serial"))
    _geometry(row)
    if row["kind"] not in KINDS or not 0<_count(row["serial"],serial):
        raise ValueError("invalid terminal identity")
    _number(row["exit_reference"],positive=True)
    _number(row["extreme"],positive=True)
    _number(row["observed_exit_r"])
    _bool(row["boundary_uncertain"])
    _bool(row["rearmed"])
    if row["rearmed"] and row["kind"]!="TARGET_OBSERVED":
        raise ValueError("invalid terminal rearm")


def export_lifecycle_state(lifecycle):
    if type(lifecycle) is not ImpulseLifecycle:
        raise ValueError("exact impulse lifecycle required")
    state={k:deepcopy(getattr(lifecycle,k)) for k in LIFECYCLE_FIELDS}
    state["suppression_reasons"]=dict(state["suppression_reasons"])
    state["closed_history"]=list(state["closed_history"])
    return {"contract":CONFIRMATION_LIFECYCLE_CONTRACT if lifecycle._confirmation_only else LIFECYCLE_CONTRACT,
            "policy":CONFIRMATION_POLICY if lifecycle._confirmation_only else POLICY,"state":state}


def restore_lifecycle_state(envelope,*,expected_identity,confirmation_only=False):
    _fields(envelope,("contract","policy","state"))
    contract=CONFIRMATION_LIFECYCLE_CONTRACT if confirmation_only else LIFECYCLE_CONTRACT
    policy=CONFIRMATION_POLICY if confirmation_only else POLICY
    reasons=REASONS | {"AWAITING_DISTINCT_FUTURES","RELEASE_EXTENDED_RESET"} if confirmation_only else REASONS
    if envelope["contract"]!=contract or envelope["policy"]!=policy:
        raise ValueError("lifecycle contract mismatch")
    state=_fields(deepcopy(envelope["state"]),LIFECYCLE_FIELDS)
    if state["identity"]!=_text(expected_identity) or state["reason"] not in reasons:
        raise ValueError("lifecycle identity or reason mismatch")
    for k in COUNTERS:
        _count(state[k])
    serial=state["serial"]
    if state["price"] is not None:
        _number(state["price"],positive=True)
        if not serial:
            raise ValueError("price without observation serial")
    for k in ("ready","boundary"):
        _bool(state[k])
    active,terminal,candidate=state["active"],state["terminal"],state["candidate"]
    if active is not None:
        _fields(active,(*GEOMETRY,"entry_grade","current_move_r"))
        _geometry(active)
        if active["entry_grade"] is not None:
            _text(active["entry_grade"])
        _number(active["current_move_r"])
        if terminal is not None or candidate is not None or state["ready"]:
            raise ValueError("conflicting active lifecycle state")
    elif state["boundary"] or state["exhaustion_streak"] or state["exhaustion_serial"] is not None:
        raise ValueError("orphan active lifecycle state")
    if state["exhaustion_serial"] is not None:
        _count(state["exhaustion_serial"],serial)
    if state["exhaustion_streak"]>=EXHAUSTION_CONFIRMATIONS:
        raise ValueError("unclosed exhausted impulse")
    if candidate is not None:
        _fields(candidate,("direction","price","serial","pressure_sequence") if confirmation_only else ("direction","price","serial"))
        if confirmation_only and not _count(candidate["pressure_sequence"]):
            raise ValueError("missing confirmation pressure watermark")
        _direction(candidate["direction"])
        _number(candidate["price"],positive=True)
        if not 0<_count(candidate["serial"],serial) or state["price"] is None:
            raise ValueError("invalid candidate watermark")
    if state["ready"] and (candidate is None or state["reason"]!="ENTRY_READY"
                            or candidate["serial"]>=serial):
        raise ValueError("invalid ready candidate")
    if terminal is not None:
        _terminal(terminal,serial)
    outcomes=state["closed_history"]
    closed=state["targets"]+state["invalidations"]+state["exhaustions"]
    if (type(outcomes) is not list or len(outcomes)!=min(16,closed)
        or state["admitted"]!=closed+int(active is not None)
        or state["uncertain_terminals"]>closed):
        raise ValueError("lifecycle outcome accounting mismatch")
    prior=0
    for row in outcomes:
        _terminal(row,serial)
        if row["serial"]<=prior or row["rearmed"]:
            raise ValueError("invalid immutable outcome history")
        prior=row["serial"]
    if terminal is not None:
        if not outcomes or any(terminal[k]!=outcomes[-1][k]
                              for k in terminal if k not in ("extreme","rearmed")):
            raise ValueError("terminal outcome mismatch")
    counts=state["suppression_reasons"]
    if (type(counts) is not dict or not set(counts)<=reasons
        or sum(_count(v) for v in counts.values())!=state["suppressed"]):
        raise ValueError("suppression accounting mismatch")
    state["suppression_reasons"]=Counter(counts)
    state["closed_history"]=deque(outcomes,maxlen=16)
    warning=state["warning_episode"]
    if warning is not None:
        if confirmation_only:
            raise ValueError("warning in confirmation-only state")
        bounds=_fields(warning,("bounds",))["bounds"]
        if type(bounds) not in (tuple,list) or len(bounds)!=2:
            raise ValueError("invalid warning bounds")
        lo,hi=(_number(v,positive=True) for v in bounds)
        if not lo<hi:
            raise ValueError("invalid warning corridor")
        state["warning_episode"]={"bounds":(lo,hi)}
    fresh=ImpulseLifecycle(confirmation_only=confirmation_only)
    for k,v in state.items():
        setattr(fresh,k,v)
    return fresh


def _pack(value,depth=0):
    """Preserve container type without executable or ambiguous object tags."""
    if depth>MAX_DEPTH:
        raise ValueError("signal payload nesting exceeded")
    if value is None or type(value) is bool:
        return value
    if type(value) is str:
        if len(value)>16384:
            raise ValueError("signal string too large")
        return value
    if type(value) in (int,float):
        return _number(value)
    if type(value) is dict:
        if any(type(k) is not str or len(k)>256 for k in value):
            raise ValueError("invalid signal payload key")
        return ["dict",[[k,_pack(v,depth+1)] for k,v in value.items()]]
    if type(value) in (list,tuple):
        return ["tuple" if type(value) is tuple else "list",
                [_pack(v,depth+1) for v in value]]
    raise ValueError("unsupported signal payload")


def _unpack(value,depth=0):
    if depth>MAX_DEPTH:
        raise ValueError("signal payload nesting exceeded")
    if type(value) is not list:
        if type(value) is dict or type(value) is tuple:
            raise ValueError("invalid signal wire value")
        return _pack(value,depth)
    if len(value)!=2 or type(value[1]) is not list:
        raise ValueError("invalid signal container")
    tag,rows=value
    if tag=="dict":
        out={}
        for row in rows:
            if (type(row) is not list or len(row)!=2 or type(row[0]) is not str
                or len(row[0])>256 or row[0] in out):
                raise ValueError("invalid signal wire key")
            out[row[0]]=_unpack(row[1],depth+1)
        return out
    if tag not in ("tuple","list"):
        raise ValueError("invalid signal container tag")
    out=[_unpack(v,depth+1) for v in rows]
    return tuple(out) if tag=="tuple" else out


def _size(state):
    try:
        size=len(json.dumps(state,allow_nan=False,separators=(",",":")).encode())
    except (TypeError,ValueError,RecursionError,OverflowError) as exc:
        raise ValueError("invalid signal store envelope") from exc
    if size>MAX_STORE_BYTES:
        raise ValueError("signal store checkpoint exceeds byte budget")


def export_store_state(store,*,confirmation_only=False):
    if type(store) is not EarlyImpulseSignalStore or store.confirmation_only is not confirmation_only:
        raise ValueError("exact signal store policy required")
    with store._lock:
        state={"contract":CONFIRMATION_STORE_CONTRACT if confirmation_only else STORE_CONTRACT,"max_signals":store.max_signals,
               "cooldown_seconds":store.cooldown_seconds,"ttl_seconds":store.signal_ttl_seconds,
               "epoch":store._feed_epoch,"suppressed":store._suppressed,
               "items":[_pack(row) for row in store._items],
               "cooldowns":[[_pack(key),stamp] for key,stamp in store._last_by_key.items()]}
    _size(state)
    return state


def _key(raw):
    if type(raw) is not tuple or len(raw)!=3:
        raise ValueError("invalid cooldown key")
    underlying,direction,pair=raw
    if underlying not in ("NIFTY","BANKNIFTY"):
        raise ValueError("invalid cooldown underlying")
    _direction(direction)
    selection=None
    if pair is not None:
        if type(pair) is not tuple or len(pair)!=6:
            raise ValueError("invalid cooldown pair")
        selection=dict(zip(("underlying","strike","expiry","expiry_type","ce_key","pe_key"),pair))
        for k in ("underlying","expiry","expiry_type","ce_key","pe_key"):
            _text(selection[k])
    canonical=EarlyImpulseSignalStore._key(dict(underlying=underlying,direction=direction,
                                                option_pair_selection=selection))
    if canonical!=raw:
        raise ValueError("noncanonical cooldown key")
    return canonical


def restore_store_state(state,*,expected_epoch,max_signals=300,cooldown_seconds=30.,signal_ttl_seconds=300.,confirmation_only=False):
    _size(state)
    _fields(state,("contract","max_signals","cooldown_seconds","ttl_seconds","epoch","suppressed","items","cooldowns"))
    contract=CONFIRMATION_STORE_CONTRACT if confirmation_only else STORE_CONTRACT
    if (state["contract"]!=contract or _count(state["epoch"])!=_count(expected_epoch)
        or not 1<=_count(state["max_signals"],300)==max_signals
        or _number(state["cooldown_seconds"],nonnegative=True)!=cooldown_seconds
        or _number(state["ttl_seconds"],positive=True)!=signal_ttl_seconds):
        raise ValueError("signal store contract mismatch")
    store=EarlyImpulseSignalStore(max_signals=max_signals,cooldown_seconds=cooldown_seconds,
                                  signal_ttl_seconds=signal_ttl_seconds,confirmation_only=confirmation_only)
    items,cooldowns=state["items"],state["cooldowns"]
    if (type(items) is not list or len(items)>max_signals or type(cooldowns) is not list
        or len(cooldowns)>store._cooldown_capacity):
        raise ValueError("signal store capacity exceeded")
    ledger={}
    for row in cooldowns:
        if type(row) is not list or len(row)!=2:
            raise ValueError("invalid cooldown row")
        key=_key(_unpack(row[0]))
        if key in ledger:
            raise ValueError("duplicate cooldown key")
        ledger[key]=_number(row[1],nonnegative=True)
    history=[]
    for encoded in items:
        row=_unpack(encoded)
        if type(row) is not dict or row.get("scanner_only") is not True or row.get("order_routing_enabled") is not False:
            raise ValueError("non scanner-only history")
        key=_key(store._key(row))
        if row.get("underlying")!=key[0] or row.get("direction")!=key[1]:
            raise ValueError("noncanonical history identity")
        if confirmation_only:
            if not is_confirmed(row):
                raise ValueError("invalid confirmed history evidence")
        elif row.get("decision_policy") is not None or not 75<=_number(row.get("score"))<=100:
            raise ValueError("invalid legacy history score/policy")
        _number(row.get("published_at_monotonic"),nonnegative=True)
        epoch=row.get("feed_epoch")
        if epoch is not None and _count(epoch)>expected_epoch:
            raise ValueError("future history epoch")
        generation=row.get("consumer_generation")
        if generation is not None and (not _count(generation) or epoch is None):
            raise ValueError("invalid history generation")
        if row.get("option_pair_evaluation_usable") is True and (
            key[2] is None or not _count(row.get("option_pair_frame_received_ns"))):
            raise ValueError("invalid usable history pair")
        history.append(row)
    store._items=deque(history,maxlen=max_signals)
    store._last_by_key=ledger
    store._feed_epoch=expected_epoch
    store._suppressed=_count(state["suppressed"])
    # No prune on restore: the caller must use the same explicit replay clock.
    # Cooldowns can outlive TTL history and survive deque eviction.
    return store
