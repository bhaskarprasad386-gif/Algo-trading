"""Local, bounded subprocess for pure Early Impulse market-feature scoring.

The caller retains canonical history, all identity/owner fences, lifecycle
and final admission. No child owns a broker socket or sends alerts. A
request timeout is a computation fault, never a market-data age cutoff.
"""
from .common_futures_projection import pressure_projection
import json
import os
import socket
import struct
import subprocess
import sys
from time import monotonic, process_time_ns

MAX_MESSAGE = 128 * 1024
HEADER = struct.Struct("!I")
LATENCY_BOUNDS_MS = (0.25,0.5,1,2,5,10,20,50,100,250,500,1000,2000)


def _remaining(deadline):
    if deadline is None:
        return None
    timeout = deadline - monotonic()
    if timeout <= 0:
        raise TimeoutError("feature process deadline")
    return timeout


def _read_exact(sock, size, deadline):
    chunks = bytearray()
    while len(chunks) < size:
        sock.settimeout(_remaining(deadline))
        data = sock.recv(size-len(chunks))
        if not data:
            raise EOFError("feature process closed")
        chunks.extend(data)
    return bytes(chunks)


def _read(sock, deadline=None):
    size = HEADER.unpack(_read_exact(sock, HEADER.size, deadline))[0]
    if not 0 < size <= MAX_MESSAGE:
        raise ValueError("feature IPC size")
    return json.loads(_read_exact(sock,size,deadline))


def _write(sock, value, deadline=None):
    data = json.dumps(value,separators=(",",":"),allow_nan=False).encode()
    if not 0 < len(data) <= MAX_MESSAGE:
        raise ValueError("feature IPC size")
    sock.settimeout(_remaining(deadline))
    sock.sendall(HEADER.pack(len(data))+data)
    return len(data)+HEADER.size


def _evaluate(request):
    from .common_futures_evidence import Evidence
    from .common_futures_pressure import Pressure
    from .early_impulse_engine import evaluate_market_features
    raw=request["pressure"]
    pressure=None
    if raw is not None:
        raw=dict(raw)
        pressure=Pressure(Evidence(**raw.pop("evidence")),**raw)
    return evaluate_market_features(request["features"],latest_available=True,
               futures_pressure=pressure,use_futures_intelligence=True) if request["futures_intelligence"] else (
               evaluate_market_features(request["features"],latest_available=True))


def _child(fd):
    import resource
    # Local process budget. Nice is relative scheduling priority, not quota.
    # No credentials or application state passed to the subprocess.
    resource.setrlimit(resource.RLIMIT_CORE,(0,0))
    limit=256*1024*1024
    resource.setrlimit(resource.RLIMIT_AS,(limit,limit))
    os.nice(10)
    with socket.socket(fileno=fd) as sock:
        while True:
            try:request=_read(sock)
            except EOFError:return
            try:
                started_cpu=process_time_ns()
                result=_evaluate(request)
                _write(sock,{"id":request["id"],"result":result,
                             "child_cpu_ns":process_time_ns()-started_cpu})
            except Exception:
                # No raw market payload or environment in fault response.
                _write(sock,{"id":request.get("id"),"error":"FEATURE_EVALUATION_FAILED"})


class FeatureProcess:
    """Single caller, one in-flight request, no queued or stale responses."""

    _module = "app.scanner.early_impulse_feature_process"

    def __init__(self, *, timeout=.25, startup_timeout=2., retry_interval=5.):
        if not 0<timeout<=2 or not timeout<=startup_timeout<=5 or not 0<retry_interval<=60:
            raise ValueError("invalid feature process limits")
        self.timeout=timeout
        self.startup_timeout=startup_timeout
        self.retry_interval=retry_interval
        self._process=self._socket=None
        self._retry_after=0.
        self.requests=self.completed=self.failures=self.suppressed=self.starts=0
        self.last_ms=self.max_ms=None
        self.child_cpu_ns=0
        self.request_bytes=0
        self.latency_counts=[0]*(len(LATENCY_BOUNDS_MS)+1)
        self.timeout_failures=0
        self.last_error=None

    def _start(self):
        parent,child=socket.socketpair()
        try:
            # Explicit exec (not forked Python execution). No inherited
            # broker descriptors or secret-valued environment variables.
            env={k:v for k,v in os.environ.items() if k in
                 ("PATH","PYTHONPATH","LANG","LC_ALL","LC_CTYPE","TZ")}
            env["PYTHONDONTWRITEBYTECODE"]="1"
            self._process=subprocess.Popen(
                [sys.executable,"-m",self._module,str(child.fileno())],
                pass_fds=(child.fileno(),),close_fds=True,env=env,
                stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            self._socket=parent
            self.starts+=1
        except BaseException:
            parent.close()
            raise
        finally:child.close()

    def close(self):
        sock,process=self._socket,self._process
        self._socket=self._process=None
        if sock is not None:sock.close()
        if process is not None:
            try:process.wait(timeout=.05)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:process.wait(timeout=.1)
                except subprocess.TimeoutExpired:
                    process.kill()
                    try:process.wait(timeout=.1)
                    except subprocess.TimeoutExpired:
                        # Retain ownership, never spawn a second worker until
                        # the old process has actually retired.
                        self._process=process

    def evaluate(self, features, *, pressure=None, futures_intelligence=False):
        if monotonic()<self._retry_after:
            self.suppressed+=1
            return None
        started=monotonic()
        self.requests+=1
        try:
            if self._process is not None and (self._process.poll() is not None or self._socket is None):
                self.close()
                if self._process is not None:raise RuntimeError("feature retirement pending")
            cold=self._process is None
            if cold:self._start()
            deadline=started+(self.startup_timeout if cold else self.timeout)
            self.request_bytes+=_write(self._socket,{"id":self.requests,"features":features,
                   "pressure":pressure_projection(pressure) if pressure is not None else None,
                   "futures_intelligence":bool(futures_intelligence)},deadline)
            reply=_read(self._socket,deadline)
            if (not isinstance(reply,dict) or reply.get("id")!=self.requests
                    or not isinstance(reply.get("result"),dict)):
                raise ValueError("feature response contract")
            result=reply["result"]
            if type(result.get("eligible")) is not bool or result.get("direction") not in ("BUY","SELL","NEUTRAL"):
                raise ValueError("invalid feature result")
            child_cpu=reply.get("child_cpu_ns")
            if type(child_cpu) is not int or child_cpu<0:
                raise ValueError("invalid child CPU telemetry")
            self.child_cpu_ns+=child_cpu
            self.completed+=1
            elapsed=(monotonic()-started)*1000
            bucket=next((i for i,bound in enumerate(LATENCY_BOUNDS_MS) if elapsed<=bound),len(LATENCY_BOUNDS_MS))
            self.latency_counts[bucket]+=1
            self.last_error=None
            return result
        except (OSError,EOFError,ValueError,TypeError,RuntimeError,OverflowError,RecursionError) as exc:
            self.failures+=1
            if isinstance(exc,TimeoutError):self.timeout_failures+=1
            self.last_error="FEATURE_PROCESS_UNAVAILABLE"
            self.close()
            self._retry_after=monotonic()+self.retry_interval
            return None
        finally:
            self.last_ms=round((monotonic()-started)*1000,3)
            self.max_ms=max(self.max_ms or 0,self.last_ms)

    def snapshot(self):
        return {"enabled":True,"running":self._process is not None and self._process.poll() is None and self._socket is not None,
                "requests":self.requests,"completed":self.completed,"failures":self.failures,
                "retry_suppressed":self.suppressed,"starts":self.starts,
                "last_ms":self.last_ms,"max_ms":self.max_ms,"last_error":self.last_error,
                "memory_address_space_limit_bytes":256*1024*1024,
                "scope":"PURE_FEATURE_SCORING_ONLY",
                "child_scoring_cpu_ms":round(self.child_cpu_ns/1e6,3),
                "request_bytes":self.request_bytes,"timeout_failures":self.timeout_failures,
                "completed_rpc_latency_histogram_ms":{"upper_bounds":list(LATENCY_BOUNDS_MS),
                    "counts":list(self.latency_counts),"last_bucket":"above_maximum"}}


if __name__=="__main__":
    if len(sys.argv)!=2:raise SystemExit(2)
    _child(int(sys.argv[1]))
