"""Bounded, single-caller checkpoint transfer for detached history IPC.

Every transfer is exclusive, ordered, digest checked and bounded by
the existing RPC frame limit. No live authority or persisted cursor.
"""
from base64 import b64encode,b64decode
from copy import deepcopy
from hashlib import sha256
import json
from time import monotonic

from .early_impulse_history_process import HistoryEngine
from .early_impulse_engine_state import export_engine_state,restore_engine_state,MAX_BYTES

CHUNK_BYTES=48*1024
MAX_TRANSFER_SECONDS=30.
CHECKPOINT_COMMANDS=("export_begin","export_chunk","export_finish",
                     "restore_begin","restore_chunk","restore_finish")


def _fields(value,names):
    if type(value) is not dict or set(value)!=set(names):
        raise ValueError("checkpoint transfer envelope")
    return value


def _manifest(raw):
    return {"size":len(raw),"sha256":sha256(raw).hexdigest()}


def _validate_manifest(manifest):
    _fields(manifest,("size","sha256"))
    size,digest=manifest["size"],manifest["sha256"]
    if (type(size) is not int or not 0<size<=MAX_BYTES
        or type(digest) is not str or len(digest)!=64
        or any(c not in "0123456789abcdef" for c in digest)):
        raise ValueError("checkpoint transfer manifest")
    return dict(manifest)


def _encode(state):
    raw=json.dumps(state,allow_nan=False,separators=(",",":")).encode()
    _validate_manifest(_manifest(raw))
    return raw


def _chunk(raw,offset):
    return {"offset":offset,"data":b64encode(raw[offset:offset+CHUNK_BYTES]).decode("ascii")}


def _decode_chunk(message,offset,size):
    _fields(message,("offset","data"))
    expected=min(CHUNK_BYTES,size-offset)
    data=message["data"]
    if (type(message["offset"]) is not int or message["offset"]!=offset
        or expected<=0 or type(data) is not str
        or len(data)!=4*((expected+2)//3)):
        raise ValueError("checkpoint chunk order or size")
    raw=b64decode(data,validate=True)
    if len(raw)!=expected or b64encode(raw).decode("ascii")!=data:
        raise ValueError("checkpoint chunk encoding")
    return raw


class CheckpointHistorySession:
    """One engine and one exclusive transfer per connection.

    Server dispatch exits on any exception. A failed transfer never
    permits ordinary calculation commands on that connection.
    """
    def __init__(self):
        self.engine=HistoryEngine()
        self.setup=None
        self._mode=None
        self._raw=None
        self._manifest=None
        self._offset=0
        self._deadline=None
        self._restored=False
        self._failed=False

    def _begin(self,mode,manifest,raw):
        self._mode,self._manifest,self._raw=mode,manifest,raw
        self._offset=0
        self._deadline=monotonic()+MAX_TRANSFER_SECONDS

    def _end(self):
        self._mode=self._manifest=self._raw=self._deadline=None
        self._offset=0

    def command(self,command,args):
        if self._failed:
            raise ValueError("checkpoint session fenced")
        try:
            return self._command(command,args)
        except Exception:
            self._failed=True
            self._end()
            raise

    def _command(self,command,args):
        if type(args) is not dict:
            raise ValueError("checkpoint command args")
        if self._mode is not None:
            if monotonic()>=self._deadline:
                raise TimeoutError("checkpoint transfer budget")
            if command not in (self._mode+"_chunk",self._mode+"_finish"):
                raise ValueError("checkpoint transfer already active")
        if command=="setup":
            if self.setup is not None:
                raise ValueError("one setup per checkpoint session")
            result=self.engine.command(command,args)
            self.setup=deepcopy(args)
            return result
        if self.setup is None:
            raise ValueError("explicit setup required")
        if command=="export_begin":
            _fields(args,())
            raw=_encode(export_engine_state(self.engine,setup=self.setup))
            self._begin("export",_manifest(raw),raw)
            return dict(self._manifest)
        if command=="export_chunk":
            _fields(args,("offset",))
            if (self._mode!="export" or type(args["offset"]) is not int
                or args["offset"]!=self._offset or self._offset>=self._manifest["size"]):
                raise ValueError("checkpoint export offset")
            result=_chunk(self._raw,self._offset)
            self._offset+=min(CHUNK_BYTES,self._manifest["size"]-self._offset)
            return result
        if command=="export_finish":
            _fields(args,("sha256",))
            if (self._mode!="export" or self._offset!=self._manifest["size"]
                or args["sha256"]!=self._manifest["sha256"]):
                raise ValueError("incomplete checkpoint export")
            result={"sha256":self._manifest["sha256"]}
            self._end()
            return result
        if command=="restore_begin":
            if self._restored or self.engine.sequence!=0:
                raise ValueError("restore requires fresh configured worker")
            manifest=_validate_manifest(args)
            self._begin("restore",manifest,bytearray())
            return {"offset":0}
        if command=="restore_chunk":
            if self._mode!="restore":
                raise ValueError("no active restore")
            raw=_decode_chunk(args,self._offset,self._manifest["size"])
            self._raw.extend(raw)
            self._offset+=len(raw)
            return {"offset":self._offset}
        if command=="restore_finish":
            _fields(args,())
            if (self._mode!="restore" or self._offset!=self._manifest["size"]
                or _manifest(self._raw)!=self._manifest):
                raise ValueError("incomplete or changed checkpoint")
            state=json.loads(self._raw)
            if _encode(state)!=self._raw:
                raise ValueError("noncanonical checkpoint encoding")
            fresh=restore_engine_state(state,setup=self.setup)
            if monotonic()>=self._deadline:
                raise TimeoutError("checkpoint restore budget")
            self.engine=fresh
            self._restored=True
            result={"sha256":self._manifest["sha256"],"sequence":fresh.sequence,
                    "journal_sequence":fresh.journal_sequence,"generation":fresh.generation,
                    "live_alert_authority":False}
            self._end()
            return result
        return self.engine.command(command,args)


def _budget(seconds):
    if type(seconds) not in (int,float) or not 0<seconds<=MAX_TRANSFER_SECONDS:
        raise ValueError("invalid checkpoint transfer budget")
    return monotonic()+seconds


def _request(transport,deadline,command,**args):
    # Cooperative whole-transfer budget plus the existing per-RPC timeout.
    # An in-flight call may exceed the cooperative deadline; retire on return.
    if monotonic()>=deadline:
        raise TimeoutError("checkpoint transfer budget")
    result=transport.request(command,**args)
    if monotonic()>=deadline:
        raise TimeoutError("checkpoint transfer budget")
    return result


def export_checkpoint(transport,*,budget_seconds=20.):
    deadline=_budget(budget_seconds)
    try:
        manifest=_validate_manifest(_request(transport,deadline,"export_begin"))
        raw=bytearray()
        while len(raw)<manifest["size"]:
            result=_request(transport,deadline,"export_chunk",offset=len(raw))
            raw.extend(_decode_chunk(result,len(raw),manifest["size"]))
        if _manifest(raw)!=manifest:
            raise ValueError("checkpoint digest mismatch")
        state=json.loads(raw)
        if _encode(state)!=raw:
            raise ValueError("noncanonical checkpoint encoding")
        result=_request(transport,deadline,"export_finish",sha256=manifest["sha256"])
        if result!={"sha256":manifest["sha256"]}:
            raise ValueError("checkpoint export receipt mismatch")
        return bytes(raw)
    except Exception:
        transport.close()
        raise


def restore_checkpoint(transport,raw,*,budget_seconds=20.):
    deadline=_budget(budget_seconds)
    try:
        if type(raw) is not bytes:
            raise ValueError("checkpoint bytes required")
        manifest=_validate_manifest(_manifest(raw))
        state=json.loads(raw)
        if _encode(state)!=raw:
            raise ValueError("noncanonical checkpoint encoding")
        if _request(transport,deadline,"restore_begin",**manifest)!={"offset":0}:
            raise ValueError("checkpoint restore begin receipt")
        for offset in range(0,len(raw),CHUNK_BYTES):
            result=_request(transport,deadline,"restore_chunk",**_chunk(raw,offset))
            next_offset=min(offset+CHUNK_BYTES,len(raw))
            if (type(result) is not dict or set(result)!={"offset"}
                or type(result["offset"]) is not int or result["offset"]!=next_offset):
                raise ValueError("checkpoint restore chunk receipt")
        result=_request(transport,deadline,"restore_finish")
        expected={"sha256":manifest["sha256"],"sequence":state["sequence"],
                  "journal_sequence":state["journal_sequence"],"generation":state["generation"],
                  "live_alert_authority":False}
        if (result!=expected or result.get("live_alert_authority") is not False
            or any(type(result[k]) is not int for k in ("sequence","generation"))
            or (result["journal_sequence"] is not None and type(result["journal_sequence"]) is not int)):
            raise ValueError("checkpoint restore final receipt")
        return result
    except Exception:
        transport.close()
        raise
