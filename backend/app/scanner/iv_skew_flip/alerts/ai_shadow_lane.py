"""Optional off-refresh AI shadow bridge. No live alert authority.

Only admitted alerts are offered, after durable persistence. Queue ownership
is bounded, lock acquisition on offer is nonblocking, all feature projection,
hashing, IPC and result validation run on a dedicated thread.
"""
from collections import deque
from datetime import datetime
import hashlib
import json
from math import isfinite
import re
from threading import Event, Lock, Thread
from time import monotonic, monotonic_ns
from zoneinfo import ZoneInfo

from .research_features import accepted_signal_features
from .research_chart import ChartHistory

IST=ZoneInfo("Asia/Kolkata")
NS=10**9
HEX=re.compile(r"[0-9a-f]{64}")
TARGETS=("early_adverse_target","strong_move_target")
QUEUE_LIMIT=4
RESULT_LIMIT=32


def _digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(",",":"),
                                    allow_nan=False).encode()).hexdigest()


class IVAIShadowLane:
    """Explicitly injected, disabled by absence; independent of Shared Runner."""
    def __init__(self,client,*,chart,expected_model_id):
        if not isinstance(chart,ChartHistory):
            raise ValueError("prevalidated pre-session chart required")
        if not isinstance(expected_model_id,str) or not HEX.fullmatch(expected_model_id):
            raise ValueError("expected frozen model digest required")
        self.client=client
        self.chart=chart
        self.model_id=expected_model_id
        self._lock=Lock()
        self._wake=Event()
        self._stop=Event()
        self._thread=None
        self._queue=deque()
        self._results=deque(maxlen=RESULT_LIMIT)
        self._stats={"offered":0,"dropped_full":0,"completed":0,"unavailable":0,
                     "invalid":0,"errors":0}
        self._generation=0

    def start(self):
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return not self._stop.is_set()
            self._queue.clear()
            self._results.clear()
            self._generation+=1
            self._stop.clear()
            self._wake.clear()
            self._thread=Thread(target=self._run,name="iv-ai-shadow-bridge",daemon=True)
            self._thread.start()
            return True

    def offer(self,candidate,*,event_id,now_ns,spot_price,spot_timestamp_ns):
        # No serialization, chart calculation, IPC or lock wait here. The
        # candidate is frozen; orchestrator owns immutable-per-evaluation
        # metadata and never mutates it after handing it off.
        if not self._lock.acquire(blocking=False):
            return False
        try:
            if self._thread is None or not self._thread.is_alive() or self._stop.is_set():
                return False
            self._stats["offered"]+=1
            if len(self._queue)>=QUEUE_LIMIT:
                self._stats["dropped_full"]+=1
                return False
            self._queue.append((self._generation,candidate,event_id,now_ns,spot_price,spot_timestamp_ns,monotonic_ns()))
            self._wake.set()
            return True
        finally:
            self._lock.release()

    def _request(self,candidate,event_id,now_ns,spot,source_ns):
        structure=candidate.metadata.get("market_structure",{})
        if (type(event_id) is not int or event_id<=0
                or type(now_ns) is not int or type(source_ns) is not int
                or not 0<source_ns<=now_ns
                or type(spot) not in (int,float) or not isfinite(spot) or spot<=0
                or structure.get("quality") not in {"OBSERVED","WARMING"}
                or structure.get("spot")!=spot or structure.get("spot_timestamp_ns")!=source_ns):
            return None
        day=datetime.fromtimestamp(now_ns//NS,IST).date().isoformat()
        if day!=self.chart.session_date or datetime.fromtimestamp(source_ns//NS,IST).date().isoformat()!=day:
            return None
        features=accepted_signal_features({"strategy":candidate.strategy,"direction":candidate.direction,
            "spot":candidate.spot,"strike":candidate.strike,"iv_change_points":candidate.iv_change_points,
            "volume_ratio":candidate.volume_ratio,"metadata":candidate.metadata})
        features.pop("futures_evidence_status")
        features.update(self.chart.features(candidate.underlying,spot,decision_ns=now_ns))
        # Missing daily/weekly history is not a live tick rejection. It only
        # prevents an unrepresentative shadow inference in this pilot.
        if any(features[k] is None for k in ("daily_high_distance_bps","weekly_high_distance_bps")):
            return None
        identity={"underlying":candidate.underlying,"expiry":candidate.expiry,"session_date":day,
                  "source_ns":source_ns,"decision_ns":now_ns}
        setup=_digest({**identity,"event_id":event_id,"strategy":candidate.strategy,
                       "direction":candidate.direction,"strike":candidate.strike})
        return {"contract":"iv-ai-shadow-request-v1",**identity,"setup_id":setup,
                "features":features,"features_sha256":_digest(features)}

    def _valid(self,request,value):
        if not isinstance(value,dict):
            return False
        if (value.get("contract")!="iv-ai-shadow-result-v1" or value.get("mode")!="SHADOW_ONLY"
                or value.get("signals_allowed") is not False or value.get("activation_allowed") is not False
                or value.get("model_id")!=self.model_id):
            return False
        if any(value.get(k)!=request[k] for k in ("underlying","expiry","session_date","setup_id",
                                                 "source_ns","decision_ns","features_sha256")):
            return False
        probs=value.get("probabilities")
        if not isinstance(probs,dict) or set(probs)!=set(TARGETS):
            return False
        def probability(x):
            return type(x) in (int,float) and isfinite(x) and 0<=x<=1
        risk, strong=probs[TARGETS[0]],probs[TARGETS[1]]
        threshold=value.get("risk_threshold")
        return (probability(risk) and (strong is None or probability(strong))
                and type(threshold) in (int,float) and threshold in tuple(i/20 for i in range(1,20))
                and type(value.get("hypothetical_risk_veto")) is bool
                and value["hypothetical_risk_veto"]==(risk>threshold))

    def _exchange(self,request):
        job=self.client.submit_with_result(request)
        if job is None:
            return "unavailable",None
        deadline=monotonic()+6.0
        while not self._stop.is_set() and monotonic()<deadline:
            response=self.client.request_result(job,timeout_seconds=.2)
            if response is not None:
                status=response.get("status")
                if status=="READY":
                    value=response.get("value")
                    return ("completed",value) if self._valid(request,value) else ("invalid",None)
                if status in {"FAILED","REJECTED"}:
                    return "unavailable",None
                # UNKNOWN can race initial admission; never resubmit.
            self._stop.wait(.05)
        return "unavailable",None

    def _run(self):
        while not self._stop.is_set():
            with self._lock:
                if self._queue:
                    item=self._queue.popleft()
                else:
                    item=None
                    self._wake.clear()
            if item is None:
                self._wake.wait(.2)
                continue
            generation,candidate,event_id,now,spot,source,offered_ns=item
            started_ns=monotonic_ns()
            try:
                request=self._request(candidate,event_id,now,spot,source)
                status,value=self._exchange(request) if request else ("unavailable",None)
            except Exception:
                status,value="errors",None
            with self._lock:
                if generation!=self._generation or self._stop.is_set():
                    continue
                self._stats[status]+=1
                if status=="completed":
                    # Research evidence only, not a decision cache. Explicitly
                    # bind to the original durable event; no next-alert reuse.
                    self._results.append({"event_id":event_id,"baseline_decision":"ACCEPTED",
                        "features":request["features"],"prediction":value,
                        "queue_delay_ns":started_ns-offered_ns,
                        "bridge_elapsed_ns":monotonic_ns()-offered_ns,
                        "publication_phase":"AFTER_DURABLE_ADMISSION"})

    def snapshot(self):
        with self._lock:
            return {"mode":"SHADOW_ONLY","signals_allowed":False,"activation_allowed":False,
                    "running":bool(self._thread and self._thread.is_alive() and not self._stop.is_set()),
                    "pending":len(self._queue),"model_id":self.model_id,
                    "counts":dict(self._stats),"recent_results":list(self._results)}

    def stop(self):
        with self._lock:
            self._generation+=1
            self._stop.set()
            self._wake.set()
            self._queue.clear()
            thread=self._thread
        if thread is not None:
            thread.join(timeout=1.0)
        # A slow/uncooperative client cannot hold the IV shutdown hostage.
        # start() refuses to create another thread until this one exits.
