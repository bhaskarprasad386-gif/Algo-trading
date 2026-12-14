"""In-process detached HistoryEngine checkpoint composition.

Private trusted state only. Fresh engine, no historical publication or
broker/alert authority. Not an IPC command or persistent cursor contract.
"""
from dataclasses import asdict,fields
from hashlib import sha256
from math import isfinite
from .early_impulse_structure import validate_structure, session_matches
import json

from .early_impulse_history_process import HistoryEngine
from .early_impulse_window_state import export_window_state,decode_window_state
from .early_impulse_publication_state import (
    export_lifecycle_state,restore_lifecycle_state,export_store_state,restore_store_state,
    _pack,_unpack,_count,
)
from .common_futures_state_codec import export_pressure_state,restore_pressure_state
from .common_futures_evidence import LaneIdentity,Evidence
from .common_futures_pressure import Pressure
from .early_impulse_confirmation import POLICY as DECISION_POLICY, GATES, is_confirmed

CONTRACT="impulse-detached-engine-state-v1"
CONFIRMATION_CONTRACT="impulse-detached-confirmation-state-v1"
MAX_BYTES=5*1024*1024


def _wire(value):
    try:
        result=json.dumps(value,allow_nan=False,separators=(",",":"),sort_keys=True).encode()
    except (ValueError,TypeError,OverflowError,RecursionError) as exc:
        raise ValueError("invalid detached state encoding") from exc
    if len(result)>MAX_BYTES:
        raise ValueError("detached engine checkpoint too large")
    return result


def _fields(value,keys):
    if type(value) is not dict or set(value)!=set(keys):
        raise ValueError("invalid engine checkpoint fields")
    return value


def _contract(setup):
    flag=setup.get("confirmation_only",False)
    if type(flag) is not bool:
        raise ValueError("invalid detached policy flag")
    return CONFIRMATION_CONTRACT if flag else CONTRACT


def _config(setup):
    # Role ordering and pinned EOD context participate in identity.
    return sha256(_wire({"setup":_pack(setup),"contract":_contract(setup)})).hexdigest()


def _oi_context(value, latest):
    if value is None:
        return None
    _fields(value,("positioning","price","sequence"))
    if (latest is None or value["positioning"] not in (None,"LONG_BUILD_UP","SHORT_COVERING","SHORT_BUILD_UP","LONG_UNWINDING")
            or type(value["price"]) not in (int,float) or not isfinite(value["price"]) or value["price"]<=0
            or type(value["sequence"]) is not int or not 0<value["sequence"]<=latest.evidence.sequence):
        raise ValueError("invalid confirmation OI watermark")
    return dict(value)


def export_engine_state(engine,*,setup):
    if type(engine) is not HistoryEngine or engine.runner is None:
        raise ValueError("configured detached engine required")
    r=engine.runner
    candidate=_contract(setup)==CONFIRMATION_CONTRACT
    with r._lock:
        if r._confirmation_only is not candidate or (candidate and r._confirmation_structure!=validate_structure(setup["structure_context"])):
            raise ValueError("detached confirmation configuration mismatch")
        if (r._impulse is None or engine.roles!=setup["roles"]
            or engine.epoch!=setup["epoch"] or engine.underlying!=setup["underlying"]
            or r._consumer_generation!=engine.generation
            or r._epoch!=engine.epoch):
            raise ValueError("detached state setup mismatch")
        lane=r._pressure_lane
        if (lane is None)!=(r._pressure_latest is None) or (lane is None)!=(r._pressure_identity is None):
            raise ValueError("incomplete pressure component")
        state={"contract":_contract(setup),"config":_config(setup),
               "sequence":engine.sequence,"journal_sequence":engine.journal_sequence,
               "generation":engine.generation,"clocks":list(engine.clocks),
               "option_records":engine.option_records,"signals":r._signals,
               "window":export_window_state(r),"lifecycle":export_lifecycle_state(r._impulse),
               "store":export_store_state(r.store,confirmation_only=candidate),
               "pressure":export_pressure_state(lane) if lane is not None else None,
               "pressure_latest":asdict(r._pressure_latest) if lane is not None else None,
               "last_result":_pack(r._last_result)}
        if candidate:
            state["confirmation_oi"]=_oi_context(r._confirmation_oi,r._pressure_latest)
    _wire(state)
    return state


def _scalar_dataclass(raw,cls,*,skip=()):
    _fields(raw,(f.name for f in fields(cls)))
    for key,value in raw.items():
        if key in skip:continue
        if value is not None and type(value) not in (str,bool,int,float):
            raise ValueError("invalid scalar pressure state")
        if type(value) is str and len(value)>256:
            raise ValueError("oversize pressure text")


def _validate_confirmation_result(result, lifecycle, latest, setup):
    """Checkpoint integrity, not authentication or a new trading decision."""
    if result is None or "decision_policy" not in result:
        # Warmup status can exist without an evaluated market decision.
        if result is not None and ("eligible" in result or "score" in result or "feed_epoch" in result):
            raise ValueError("legacy decision in confirmation checkpoint")
        if lifecycle.ready:
            raise ValueError("ready lifecycle lacks confirmation decision")
        return
    gates=result.get("confirmation_gates")
    if (result.get("decision_policy")!=DECISION_POLICY
        or result.get("underlying")!=setup["underlying"]
        or "score" not in result or result["score"] is not None
        or type(gates) is not dict or set(gates)!=set(GATES)
        or any(type(v) is not bool for v in gates.values())
        or result.get("eligible") is not all(gates.values())
        or type(result.get("publication_ready")) is not bool):
        raise ValueError("invalid confirmation checkpoint decision")
    sequence=result.get("pressure_sequence")
    if latest is None:
        if sequence is not None:
            raise ValueError("confirmation decision without pressure lane")
    elif type(sequence) is not int or sequence!=latest.evidence.sequence:
        raise ValueError("confirmation result pressure watermark mismatch")
    if result["eligible"] and not is_confirmed(result):
        raise ValueError("invalid eligible confirmation checkpoint")
    if result["publication_ready"] and not result["eligible"]:
        raise ValueError("unconfirmed publication-ready result")
    if lifecycle.ready and (not result["publication_ready"] or lifecycle.candidate is None
                            or result["direction"]!=lifecycle.candidate["direction"]
                            or result["entry"]!=lifecycle.price):
        raise ValueError("confirmation lifecycle/result mismatch")


def restore_engine_state(state,*,setup):
    _wire(state)
    candidate=_contract(setup)==CONFIRMATION_CONTRACT
    keys=("contract","config","sequence","journal_sequence","generation","clocks",
          "option_records","signals","window","lifecycle","store","pressure","pressure_latest","last_result")
    _fields(state,keys+("confirmation_oi",) if candidate else keys)
    if state["contract"]!=_contract(setup) or state["config"]!=_config(setup):
        raise ValueError("engine checkpoint contract mismatch")
    sequence=_count(state["sequence"])
    generation=_count(state["generation"])
    clocks=state["clocks"]
    if (type(clocks) is not list or len(clocks)!=2 or not all(_count(c) for c in clocks)
        or clocks[0]<setup["mono"] or generation<setup["generation"]):
        raise ValueError("engine clock or generation mismatch")
    journal=state["journal_sequence"]
    if journal is not None and (not sequence or _count(journal)<sequence):
        raise ValueError("invalid journal sequence watermark")
    option_records=_count(state["option_records"],sequence)
    signals=_count(state["signals"],sequence)
    current={**setup,"generation":generation,"mono":clocks[0],"wall":clocks[1]}
    window=decode_window_state(state["window"],setup=current,mono=clocks[0],wall=clocks[1])
    spot=next(k for k,v in setup["roles"].items() if v=="spot")
    future=next(k for k,v in setup["roles"].items() if v=="future")
    lifecycle=restore_lifecycle_state(state["lifecycle"],expected_identity=spot,confirmation_only=candidate)
    store=restore_store_state(state["store"],expected_epoch=setup["epoch"],confirmation_only=candidate)
    if lifecycle.admitted!=signals or window["evaluations"]+option_records>sequence:
        raise ValueError("engine component accounting mismatch")
    lane=identity=latest=None
    pressure,raw=state["pressure"],state["pressure_latest"]
    if (pressure is None)!=(raw is None):
        raise ValueError("incomplete pressure state")
    if pressure is not None:
        identity=LaneIdentity(**pressure["identity"])
        if (identity.underlying!=setup["underlying"] or identity.contract!=future
            or identity.generation!=f'{setup["epoch"]}:{generation}'):
            raise ValueError("pressure lane identity mismatch")
        lane=restore_pressure_state(pressure,expected_identity=identity)
        _scalar_dataclass(raw,Pressure,skip=("evidence",))
        _scalar_dataclass(raw["evidence"],Evidence)
        evidence=Evidence(**raw["evidence"])
        if (type(evidence.sequence) is not int or not 0<evidence.sequence<=clocks[0]
            or evidence.sequence!=lane._evidence._sequence
            or type(evidence.source_ns) is not int or evidence.source_ns<=0):
            raise ValueError("latest pressure watermark mismatch")
        latest=Pressure(**{**raw,"evidence":evidence})
    oi=_oi_context(state["confirmation_oi"],latest) if candidate else None
    if candidate and lifecycle.candidate is not None and (latest is None or lifecycle.candidate["pressure_sequence"]>latest.evidence.sequence):
        raise ValueError("candidate pressure watermark exceeds lane")
    result=_unpack(state["last_result"])
    if result is not None:
        if type(result) is not dict:
            raise ValueError("invalid last result")
        if "feed_epoch" in result and (
            type(result["feed_epoch"]) is not int or result["feed_epoch"]!=setup["epoch"]
            or type(result.get("consumer_generation")) is not int
            or result["consumer_generation"]!=generation):
            raise ValueError("last result generation mismatch")
    if candidate:
        _validate_confirmation_result(result,lifecycle,latest,setup)
    # All component decoding precedes creation of the replacement engine.
    engine=HistoryEngine()
    engine.setup(**current)
    r=engine.runner
    for key,value in window.items():setattr(r,"_"+key,value)
    r._impulse,r.store=lifecycle,store
    r._pressure_lane,r._pressure_identity,r._pressure_latest=lane,identity,latest
    r._confirmation_oi=oi
    r._last_result,r._signals=result,signals
    engine.sequence,engine.journal_sequence=sequence,journal
    engine.option_records=option_records
    return engine
