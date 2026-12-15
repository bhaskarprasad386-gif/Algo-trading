"""Private bounded provider-session fence checkpoint, never public telemetry."""
from .early_impulse_provider_session import (
    ProviderSessionFence,_Session,MAX_RETIRED_SESSIONS_PER_KEY,
)

CONTRACT="impulse-provider-fence-v1"


def _ns(value):
    if type(value) is not int or not 0<=value<10**19:
        raise ValueError("invalid provider receive watermark")
    return value


def _identifier(value):
    if type(value) is not str or not value.strip() or len(value)>256:
        raise ValueError("invalid provider identity")
    return value


def export_provider_state(fence):
    if type(fence) is not ProviderSessionFence:
        raise ValueError("exact provider fence required")
    return {"contract":CONTRACT,"keys":sorted(fence._keys),"floor_ns":fence.floor_ns,
            "exhausted":fence.exhausted,
            "states":{key:{"current":s.current,"retired":sorted(s.retired),
                           "last_receive_ns":s.last_receive_ns}
                      for key,s in fence._states.items()}}


def restore_provider_state(state,*,expected_keys,maximum_receive_ns):
    expected=ProviderSessionFence(expected_keys)
    for key in expected._keys:_identifier(key)
    ceiling=_ns(maximum_receive_ns)
    if (type(state) is not dict or set(state)!={"contract","keys","floor_ns","exhausted","states"}
        or state["contract"]!=CONTRACT or state["keys"]!=sorted(expected._keys)
        or type(state["exhausted"]) is not bool):
        raise ValueError("provider checkpoint identity mismatch")
    floor=_ns(state["floor_ns"])
    if floor>ceiling:
        raise ValueError("provider floor exceeds replay clock")
    rows=state["states"]
    if type(rows) is not dict or not set(rows)<=expected._keys:
        raise ValueError("invalid provider state keys")
    restored={}
    for key,row in rows.items():
        if type(row) is not dict or set(row)!={"current","retired","last_receive_ns"}:
            raise ValueError("invalid provider session state")
        current=row["current"]
        if current is not None:_identifier(current)
        retired=row["retired"]
        if type(retired) is not list or len(retired)>MAX_RETIRED_SESSIONS_PER_KEY:
            raise ValueError("provider retired capacity exceeded")
        for value in retired:_identifier(value)
        if retired!=sorted(set(retired)) or current in retired or (retired and current is None):
            raise ValueError("invalid retired provider identity")
        receive=_ns(row["last_receive_ns"])
        if not 0<receive<=ceiling:
            raise ValueError("invalid provider receive watermark")
        restored[key]=_Session(current,set(retired),receive)
    if (bool(floor)!=any(s.retired for s in restored.values())
        or (floor and not any(s.retired and s.last_receive_ns>=floor for s in restored.values()))
        or (state["exhausted"] and not any(len(s.retired)==MAX_RETIRED_SESSIONS_PER_KEY for s in restored.values()))):
        raise ValueError("provider transition accounting mismatch")
    expected._states=restored
    expected.floor_ns=floor
    expected.exhausted=state["exhausted"]
    return expected
