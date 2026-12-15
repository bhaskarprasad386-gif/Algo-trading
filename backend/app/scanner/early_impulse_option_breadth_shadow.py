"""Read-only bounded option-window shadow, never an alert authority."""
from math import isfinite
from .early_impulse_option_breadth import WINDOWS, option_breadth
from .early_impulse_option_record import option_row
from .early_impulse_provider_session import ProviderSessionFence, SessionDecision
from .early_impulse_structure import source_day
from .early_impulse_option_release_tracker import OptionReleaseTracker, NS

def select_breadth_descriptors(active, pair, underlying):
    """Keep only complete, unambiguous active pairs in the selected ATM family."""
    if not pair or len(pair)!=2 or underlying not in WINDOWS:
        return ()
    family,width,step=WINDOWS[underlying]
    ce,pe=pair
    atm,expiry=ce.strike,ce.expiry
    allowed={atm+i*step for i in range(-width,width+1)}
    groups={}
    for key,d in active.items():
        if (getattr(d.key,"value",None)!=key or d.underlying!=underlying
                or d.instrument_type!="option" or d.expiry!=expiry or d.expiry_type!=family
                or d.strike not in allowed or d.option_type not in ("CE","PE")
                or (d.exchange,d.segment,d.key.exchange,d.key.segment)!=("NFO",)*4):
            continue
        groups.setdefault(d.strike,{}).setdefault(d.option_type,[]).append(d)
    selected=[]
    for strike, legs in sorted(groups.items()):
        if len(legs.get("CE",()))==len(legs.get("PE",()))==1:
            selected.extend((legs["CE"][0],legs["PE"][0]))
    return tuple(selected) if ce in selected and pe in selected else ()

class BreadthShadow:
    def __init__(self, identities, *, underlying, atm, expiry, epoch, generation, floor_ns):
        self.identities=dict((i[0],i) for i in identities)
        self.underlying,self.atm,self.expiry=underlying,atm,expiry
        self.epoch,self.generation=epoch,generation
        self.floor_ns=floor_ns
        self.rows={}
        self.fences={key:ProviderSessionFence((key,)) for key in self.identities}
        self.rejected=0
        self.resets=0
        self.exhausted=False
        self.tracker=OptionReleaseTracker(underlying)
        self.last_sample_ns=0

    def reset(self, generation, floor_ns):
        self.rows.clear()
        self.tracker.reset()
        self.last_sample_ns=0
        self.floor_ns=max(self.floor_ns,floor_ns)
        self.generation=generation
        self.resets+=1

    def observe(self, record):
        key=record.instrument.value
        received=record.received_at_monotonic_ns
        if self.exhausted or key not in self.fences or type(received) is not int or received<self.floor_ns:
            self.rejected+=1
            return
        decision=self.fences[key].observe(key,record.provider_session_id,received)
        if decision is SessionDecision.EXHAUSTED:
            self.exhausted=True
            self.rows.clear()
            self.tracker.reset()
            return
        if decision is SessionDecision.REJECT:
            self.rejected+=1
            return
        if decision is SessionDecision.CHANGED:
            self.reset(self.generation,received)
        # A known-invalid quote retires this leg, never creates directional evidence.
        if not all(type(v) in (int,float) and isfinite(v) and v>0
                   for v in (record.ltp,record.bid,record.ask)) or record.bid>record.ask:
            self.rows.pop(key,None)
            self.rejected+=1
            return
        self.rows[key]=option_row(record,self.rows.get(key,{}),
                                  epoch=self.epoch,generation=self.generation)
        source=record.exchange_timestamp_ns
        if (type(source) is int and 0<source<10**19
                and received-self.last_sample_ns>=NS):
            self.last_sample_ns=received
            report=option_breadth(tuple(self.rows.values()),underlying=self.underlying,
                                  atm=self.atm,expiry=self.expiry,session=source_day(source),
                                  epoch=self.epoch,generation=self.generation)
            self.tracker.observe_breadth(report,received)

    def observe_future(self,record):
        if not self.exhausted:
            self.tracker.observe_future(record)

    def snapshot(self, wall_ns):
        result=option_breadth(tuple(self.rows.values()),underlying=self.underlying,
                             atm=self.atm,expiry=self.expiry,session=source_day(wall_ns),
                             epoch=self.epoch,generation=self.generation)
        return {**result,"live_alert_authority":False,
                "selected_contracts":len(self.identities),"cached_contracts":len(self.rows),
                "provider_fence_exhausted":self.exhausted,"rejected":self.rejected,
                "resets":self.resets,"release_tracking":self.tracker.snapshot()}
