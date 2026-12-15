"""Positioning-only transport and bounded read-only recovery policies.

Identity, cardinality and resource protection, never market data age.
The VPT-X defaults of the common arrival recovery class are unchanged.
"""
from fnmatch import fnmatchcase
import json
import os
from pathlib import Path

from app.scanner.vptx_arrival_recovery import (
    ReadOnlyJournal, JOURNAL_SOURCE, PAGE_SIZE, RING_CAPACITY, CONTEXT_COUNT,
    identity, _compact_payload,
)
from .live_engine import SYMBOLS, epoch

MAX_ROW_BYTES=16*1024
MAX_SHARDS=256
MAX_DIRECTORY_ENTRIES=4096
MAX_IDENTITY=160
MAX_EPOCHS=16
_FIELDS=frozenset(("key","session","timestamp_ns","canonical_ns","sequence","received_ns",
                   "price","bid","ask","bid_qty","ask_qty","volume","oi","expiry","ordinal"))
_INTS=("timestamp_ns","canonical_ns","received_ns","sequence")
_MARKET=("price","bid","ask","bid_qty","ask_qty","volume","oi")


def valid_row(row):
    # Null or malformed small scalar market values remain partial evidence;
    # nested/large data is not a normalized compact transport record.
    if not isinstance(row,dict) or not row.keys()<=_FIELDS:
        return False
    instrument=row.get("key")
    session=row.get("session")
    expiry=row.get("expiry")
    if (not isinstance(instrument,str) or not 0<len(instrument)<=MAX_IDENTITY or
            (session is not None and (not isinstance(session,str) or not 0<len(session)<=MAX_IDENTITY)) or
            (expiry is not None and (not isinstance(expiry,str) or not 0<len(expiry)<=32))):
        return False
    for name in _INTS:
        value=row.get(name)
        if value is not None and (type(value) is not int or not 0<=value<10**19):return False
    if not (row.get("canonical_ns") or row.get("timestamp_ns")):return False
    for name in _MARKET:
        x=row.get(name)
        if x is not None and type(x) not in (int,float,bool) and (not isinstance(x,str) or len(x)>32):
            return False
    return True


class TransportFence:
    """Reject corrupt/regressed publications before either symbol cursor moves.

    A real late observation in the current arrival ring is still accepted.
    The retirement list is a bounded identity fence, not a time window.
    """
    def __init__(self):
        self.retired={(s,k):[] for s in SYMBOLS for k in ("index","future")}
        self.active={}
        self.faults={s:0 for s in SYMBOLS}
        self.reasons={s:None for s in SYMBOLS}

    def validate(self,frame,cursors):
        bad={}
        tables={name:frame.get(name) for name in ("tapes","arrivals")}
        for symbol in SYMBOLS:
            for kind in ("index","future"):
                lane=(symbol,kind)
                rows={}
                reason=None
                for name,cap in (("tapes",CONTEXT_COUNT),("arrivals",RING_CAPACITY)):
                    table=tables[name]
                    bundle=table.get(symbol) if isinstance(table,dict) else None
                    records=bundle.get(kind) if isinstance(bundle,dict) else None
                    if not isinstance(records,list) or len(records)>cap:
                        reason="INVALID_LANE_SHAPE";break
                    if not all(valid_row(r) for r in records):
                        reason="INVALID_COMPACT_ROW";break
                    rows[name]=records
                if reason:
                    bad[symbol]=reason;break
                tape,arrivals=rows["tapes"],rows["arrivals"]
                if bool(tape)!=bool(arrivals):
                    bad[symbol]="INCOMPLETE_LANE";break
                if not tape:continue
                if (any(type(r.get("ordinal")) is not int or not 0<r["ordinal"]<10**19 for r in arrivals)
                        or any(b["ordinal"]!=a["ordinal"]+1 for a,b in zip(arrivals,arrivals[1:]))):
                    bad[symbol]="INVALID_ORDINAL_SEQUENCE";break
                current=epoch(tape[-1])
                if current[-1] is None or any(r["key"]!=current[0] for r in (*tape,*arrivals)):
                    bad[symbol]="MIXED_CONTRACT_IDENTITY";break
                previous=self.active.get(lane)
                if (current in self.retired[lane] or
                        (previous and current[-1]<previous[-1])):
                    bad[symbol]="RETIRED_SOURCE_EPOCH";break
                prior=cursors.get(lane)
                if prior and prior[0][0]==current[0] and prior[0]==current:
                    ordinal=prior[1]["ordinal"]
                    if arrivals[-1]["ordinal"]<ordinal:
                        bad[symbol]="ORDINAL_REGRESSION";break
                    offset=ordinal-arrivals[0]["ordinal"]
                    if 0<=offset<len(arrivals) and (identity(arrivals[offset])!=identity(prior[1]) or
                            epoch(arrivals[offset])!=epoch(prior[1])):
                        bad[symbol]="ORDINAL_IDENTITY_CONFLICT";break
        # Distinct spot/futures/index lanes must never alias a contract key.
        owners={}
        for s in SYMBOLS:
            if s in bad:continue
            for k in ("index","future"):
                tape=tables["tapes"][s][k]
                if tape:
                    contract=tape[-1]["key"]
                    if contract in owners:
                        bad[s]=bad[owners[contract]]="DUPLICATE_CONTRACT_LANE"
                    owners[contract]=s
        for s in SYMBOLS:
            self.reasons[s]=bad.get(s)
            if s in bad:
                self.faults[s]+=1
                continue
            for k in ("index","future"):
                lane=(s,k)
                tape=tables["tapes"][s][k]
                if not tape:continue
                current=epoch(tape[-1])
                previous=self.active.get(lane)
                if previous is not None and previous!=current:
                    retired=self.retired[lane]
                    retired.append(previous)
                    if len(retired)>MAX_EPOCHS:retired.pop(0)
                self.active[lane]=current
        return set(bad)


class PositioningJournal(ReadOnlyJournal):
    """Only this scanner gets extra cardinality and payload-size guards."""
    def paths(self):
        base=self.base
        pattern=f"{base.stem}_????_??_??{base.suffix or '.sqlite3'}"
        result=[base] if base.is_file() else []
        with os.scandir(base.parent) as entries:
            for i,entry in enumerate(entries,1):
                if i>MAX_DIRECTORY_ENTRIES:
                    raise ValueError("journal directory evidence exceeds bounded inspection")
                if fnmatchcase(entry.name,pattern) and entry.is_file():
                    result.append(Path(entry.path))
                    if len(result)>MAX_SHARDS:
                        raise ValueError("journal shard evidence exceeds bounded inspection")
        return tuple(sorted(set(result)))

    @staticmethod
    def checked(rows,key):
        for seq,stamp,raw in rows:
            if (type(seq) is not int or seq<=0 or type(stamp) is not int or stamp<=0
                    or not isinstance(raw,str) or len(raw.encode())>MAX_ROW_BYTES):
                raise ValueError("oversized or malformed journal row")
            compact=_compact_payload(key,stamp,json.loads(raw))
            if not valid_row(compact):
                raise ValueError("invalid normalized journal identity")
        return rows

    def anchor(self,row):
        for path in self._anchor_paths(row):
            rows=self._query(path,"""SELECT sequence,timestamp_ns,
                CASE WHEN length(payload_json)<=? THEN payload_json ELSE NULL END
                FROM data_catalog WHERE source=? AND instrument=? AND timeframe='tick' AND timestamp_ns=?
                ORDER BY sequence LIMIT 128""",(MAX_ROW_BYTES,JOURNAL_SOURCE,row["key"],row.get("canonical_ns") or row["timestamp_ns"]))
            for seq,stamp,raw in self.checked(rows,row["key"]):
                other=_compact_payload(row["key"],stamp,json.loads(raw))
                if identity(other)==identity(row) and epoch(other)==epoch(row):return seq
        return None

    def page(self,path,key,after,through):
        rows=self._query(path,"""SELECT sequence,timestamp_ns,
            CASE WHEN length(payload_json)<=? THEN payload_json ELSE NULL END
            FROM data_catalog WHERE source=? AND instrument=? AND timeframe='tick' AND sequence>? AND sequence<?
            ORDER BY sequence LIMIT ?""",(MAX_ROW_BYTES,JOURNAL_SOURCE,key,after,through,PAGE_SIZE))
        return self.checked(rows,key)
