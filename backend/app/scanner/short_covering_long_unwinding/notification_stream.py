"""Bounded causal event export; no Telegram, database, broker or network code."""
from collections import deque
from hashlib import sha256
import json
from uuid import uuid4

MAX_STREAM=32
STRATEGY="POSITIONING"
STAGES={"PRE_IMPULSE","TRIGGERED","ACCELERATION","EXHAUSTION","INVALIDATED","MISSED"}


def digest(parts):
    return sha256(json.dumps(parts,separators=(",",":"),ensure_ascii=True).encode()).hexdigest()


class NotificationStream:
    def __init__(self):
        self.id=uuid4().hex
        self.ordinal=0
        self.events=deque(maxlen=MAX_STREAM)
        self.faults=0

    def snapshot(self):
        return {"id":self.id,"last_ordinal":self.ordinal,"events":list(self.events),
                "event_faults":self.faults}

    def emit(self,symbol,identity,source_key,setup,event,generation):
        if event["state"] not in STAGES:
            return
        # Setup anchor uses full canonical identity (including receive/seq);
        # do not deduplicate unrelated contracts merely by wall-clock time.
        if event["state"]=="PRE_IMPULSE":
            setup.notification_anchor=tuple(source_key)
        anchor=getattr(setup,"notification_anchor",None)
        if anchor is None:
            self.faults+=1
            return
        contract,provider_session,expiry,day=identity
        if (not isinstance(contract,str) or not 0<len(contract)<=160 or
                not isinstance(provider_session,str) or not 0<len(provider_session)<=160 or
                not isinstance(expiry,str) or not 0<len(expiry)<=32 or
                not isinstance(day,str) or len(day)!=10 or
                not isinstance(generation,str) or not 0<len(generation)<=128):
            self.faults+=1
            return
        setup_id=digest([STRATEGY,symbol,identity,anchor,event["direction"]])
        event_id=digest([setup_id,event["state"],source_key])
        if any(e["event_id"]==event_id for e in self.events):
            return
        self.ordinal+=1
        self.events.append({"ordinal":self.ordinal,"event_id":event_id,"setup_id":setup_id,
            "underlying":symbol,"contract":contract,"expiry":expiry,"session_date":day,
            "generation":generation,"state":event["state"],"direction":event["direction"],
            "positioning":event["positioning"],"source_ns":event["source_ns"],
            "arm_source_ns":anchor[0],"price":event["price"],"score":event["score"],
            "trigger_level":event["trigger_level"],"entry_limit":event["entry_limit"],
            "invalidation_level":event["invalidation_level"],"reason":event["reason"],
            **({"oi_confirmation":event["oi_confirmation"]} if "oi_confirmation" in event else {})})
