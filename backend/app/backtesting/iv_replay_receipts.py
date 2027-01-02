"""Read-only, exact content-addressed Angel One IV receipt verification.

The bundle stores exact existing receipt bytes, never inferred values.
Checks reference, envelope, roster, units, contract and capture clocks;
not broker authenticity, WS ordering, scanner state or signal authorization.
"""
from collections import OrderedDict
from datetime import date
from hashlib import sha256
import json
from math import isfinite
import re

MAX_RECEIPT_BYTES=64*1024
MAX_BUNDLE_BYTES=512*1024**2
MAX_RECEIPTS=10_000
CACHE_LIMIT=32
HEX=re.compile(r"[0-9a-f]{64}")
SESSION=re.compile(r"[0-9a-f]{32}")
SCOPES={"NIFTY_WEEKLY":("NIFTY","WEEKLY",26),
        "BANKNIFTY_MONTHLY":("BANKNIFTY","MONTHLY",22)}
BUNDLE_TABLE="native_iv_receipts"
BUNDLE_SCHEMA="CREATE TABLE native_iv_receipts (digest TEXT PRIMARY KEY NOT NULL, payload BLOB NOT NULL) WITHOUT ROWID"
VERIFIED="VERIFIED_EXACT_RECEIPT"
ABSENT_REFERENCE="MISSING_REFERENCE"
ABSENT_BUNDLE_ENTRY="MISSING_BUNDLE_ENTRY"
NOT_REQUESTED="NOT_REQUESTED"


class ReceiptError(ValueError):
    pass


def _pairs(pairs):
    result={}
    for key,value in pairs:
        if key in result: raise ReceiptError("duplicate native capture JSON key")
        result[key]=value
    return result


def _constant(value):
    raise ReceiptError("nonfinite native capture JSON constant")


def _positive(v,maximum=float("inf")):
    return type(v) in (int,float) and isfinite(v) and 0<v<=maximum


def _clock(v):
    return type(v) is int and 0<v<2**63


def _expiry(value):
    try: return isinstance(value,str) and date.fromisoformat(value).isoformat()==value
    except ValueError: return False


def decode_receipt(raw,digest):
    """Validate production v1 capture envelope and produce bounded exact rows."""
    if (not isinstance(digest,str) or not HEX.fullmatch(digest) or type(raw) is not bytes
            or not 0<len(raw)<=MAX_RECEIPT_BYTES or sha256(raw).hexdigest()!=digest):
        raise ReceiptError("native receipt content hash or byte bound mismatch")
    try:
        capture=json.loads(raw,object_pairs_hook=_pairs,parse_constant=_constant)
        encoded=json.dumps(capture,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode("ascii")
    except (TypeError,ValueError,UnicodeError,RecursionError,OverflowError) as exc:
        raise ReceiptError("invalid native receipt JSON") from exc
    if encoded!=raw:
        raise ReceiptError("native receipt does not match canonical production encoding")
    if not isinstance(capture,dict):
        raise ReceiptError("invalid native receipt envelope")
    stream=capture.get("stream")
    if not isinstance(stream,str) or stream not in SCOPES:
        raise ReceiptError("unsupported native receipt stream")
    symbol,kind,maximum=SCOPES[stream]
    stamp=capture.get("captured_at_ns")
    attempted=capture.get("attempted_at_ns")
    session=capture.get("session")
    if (type(capture.get("version")) is not int or capture["version"]!=1
            or capture.get("scope")!="ACCEPTED_REST_RESPONSE_NOT_WS_PAIRING"
            or capture.get("source")!="ANGEL_ONE_OPTION_GREEKS"
            or capture.get("clock")!="LOCAL_RESPONSE_CAPTURE" or capture.get("iv_unit")!="DECIMAL"
            or capture.get("authorizes_signals") is not False or capture.get("orders_enabled") is not False
            or not isinstance(session,str) or not SESSION.fullmatch(session)
            or not _clock(capture.get("sequence")) or not _clock(capture.get("roster_generation"))
            or not _clock(stamp) or not _clock(attempted) or attempted>stamp):
        raise ReceiptError("invalid native receipt source, clock or authority envelope")
    universe=capture.get("universe")
    if (not isinstance(universe,dict) or universe.get("underlying")!=symbol
            or universe.get("expiry_type")!=kind or not _expiry(universe.get("expiry"))
            or universe.get("spot_exchange")!="NSE" or universe.get("option_exchange")!="NFO"):
        raise ReceiptError("native receipt roster scope mismatch")
    expiry=universe["expiry"]
    contracts=universe.get("contracts")
    values=capture.get("values")
    if (not isinstance(contracts,list) or not 1<=len(contracts)<=maximum
            or not isinstance(values,list) or len(values)>len(contracts)
            or type(capture.get("expected_contracts")) is not int
            or type(capture.get("available_contracts")) is not int
            or capture["expected_contracts"]!=len(contracts) or capture["available_contracts"]!=len(values)):
        raise ReceiptError("native receipt roster or value count mismatch")
    roster=set(); tokens=set(); legs=set()
    for c in contracts:
        if not isinstance(c,dict):
            raise ReceiptError("invalid native receipt contract")
        token,strike,side=c.get("token"),c.get("strike"),c.get("option_type")
        if (not isinstance(token,str) or not token.strip() or len(token)>64
                or not _positive(strike) or side not in ("CE","PE") or c.get("exchange")!="NFO"
                or c.get("expiry")!=expiry or type(c.get("lot_size")) is not int or c["lot_size"]<=0
                or token in tokens or (strike,side) in legs):
            raise ReceiptError("duplicate or invalid native receipt contract identity")
        tokens.add(token); legs.add((strike,side)); roster.add((symbol,expiry,strike,side,token))
    exact={}
    for row in values:
        if not isinstance(row,dict):
            raise ReceiptError("invalid native receipt value row")
        ss=row.get("strike"); token=row.get("token"); side=row.get("option_type")
        if (not _positive(ss) or not isinstance(token,str) or side not in ("CE","PE")
                or row.get("underlying")!=symbol or row.get("expiry")!=expiry):
            raise ReceiptError("invalid native receipt value identity")
        key=(symbol,expiry,ss,side,token)
        if (key not in roster or key in exact or row.get("source")!="ANGEL_ONE"
                or type(row.get("captured_at_ns")) is not int or row["captured_at_ns"]!=stamp
                or not _positive(row.get("value"),5.0)):
            raise ReceiptError("native receipt value/clock/contract mismatch")
        exact[key]=round(row["value"]*100.0,4)
    return {"identity":(session,capture["sequence"]),"stream":stream,"captured_at_ns":stamp,
            "roster_generation":capture["roster_generation"],"exact":exact}


class ReceiptVerifier:
    """Keyed read-only access with bounded cache; never scans broker or files by time."""
    def __init__(self,db):
        self.db=db
        self.cache=OrderedDict()
        self.sequences={}
        self.seen=set()
        row=db.execute("SELECT type,sql FROM sqlite_master WHERE name=?",(BUNDLE_TABLE,)).fetchone()
        cols=list(db.execute("PRAGMA table_info(native_iv_receipts)"))
        if (row is None or row[0]!="table" or "WITHOUT ROWID" not in (row[1] or "").upper()
                or [(c[1],c[2].upper(),c[3],c[5]) for c in cols]!=[("digest","TEXT",1,1),("payload","BLOB",1,0)]):
            raise ReceiptError("invalid read-only native receipt bundle schema")
        # Count with a bounded index scan instead of an unbounded COUNT(*).
        if db.execute("SELECT 1 FROM native_iv_receipts LIMIT 1 OFFSET ?",(MAX_RECEIPTS,)).fetchone():
            raise ReceiptError("native receipt bundle entry limit exceeded")

    def _load(self,digest):
        if digest in self.cache:
            entry=self.cache.pop(digest); self.cache[digest]=entry
            return entry
        if digest not in self.seen:
            if len(self.seen)>=MAX_RECEIPTS: raise ReceiptError("native receipt reference limit exceeded")
            self.seen.add(digest)
        row=self.db.execute("SELECT payload FROM native_iv_receipts WHERE digest=? AND typeof(payload)='blob' AND length(payload) BETWEEN 1 AND ?",(digest,MAX_RECEIPT_BYTES)).fetchone()
        if row is None:
            if self.db.execute("SELECT 1 FROM native_iv_receipts WHERE digest=?",(digest,)).fetchone():
                raise ReceiptError("native receipt payload type or size mismatch")
            entry=None
        else:
            entry=decode_receipt(row[0],digest)
            key=entry["identity"]
            previous=self.sequences.get(key)
            if previous is not None and previous!=digest:
                raise ReceiptError("conflicting receipt digests for capture session and sequence")
            self.sequences[key]=digest
        self.cache[digest]=entry
        if len(self.cache)>CACHE_LIMIT: self.cache.popitem(last=False)
        return entry

    def verify(self,row,digest):
        if digest is None: return ABSENT_REFERENCE
        if not isinstance(digest,str) or not HEX.fullmatch(digest):
            raise ReceiptError("invalid native IV receipt reference")
        entry=self._load(digest)
        if entry is None: return ABSENT_BUNDLE_ENTRY
        stamp=row["iv_timestamp_ns"]; sampled=row["sampled_at_ns"]
        key=tuple(row[f] for f in ("underlying","expiry","strike","option_type","token"))
        if (not _clock(stamp) or not _clock(sampled) or stamp>sampled or stamp!=entry["captured_at_ns"]
                or row.get("iv_source")!="ANGEL_ONE" or row.get("iv_input")!="BROKER_NATIVE"
                or not _positive(row.get("iv"),500.0) or key not in entry["exact"]
                or row["iv"]!=entry["exact"][key]):
            raise ReceiptError("persisted native IV sample conflicts with exact receipt value, clock or contract")
        return VERIFIED
