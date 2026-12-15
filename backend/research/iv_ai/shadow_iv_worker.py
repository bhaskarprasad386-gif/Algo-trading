"""Resident, read-only IV AI shadow inference; no application or broker I/O."""
import hashlib
import json
import os
import re
import stat
from datetime import date, datetime
from math import isfinite
from pathlib import Path
from zoneinfo import ZoneInfo

from train_iv_models import canonical, encode, FEATURE_NAMES, ENCODED_NAMES, SYMBOLS, TARGETS
import numpy as np
import lightgbm as lgb

MAX_ARTIFACT=16*1024*1024
HEX=re.compile(r"[0-9a-f]{64}")
IST=ZoneInfo("Asia/Kolkata")
NS=10**9
GRID=tuple(i/20 for i in range(1,20))


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def read_pinned(path, expected):
    """Read only bounded root-owned regular artifacts with operator-pinned bytes."""
    if not isinstance(expected,str) or not HEX.fullmatch(expected):
        raise ValueError("missing artifact digest pin")
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    with os.fdopen(fd,"rb") as stream:
        info=os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid!=0 or info.st_mode&0o022:
            raise ValueError("artifact must be root-owned and not group/other writable")
        raw=stream.read(MAX_ARTIFACT+1)
    if len(raw)>MAX_ARTIFACT or hashlib.sha256(raw).hexdigest()!=expected:
        raise ValueError("artifact size or digest mismatch")
    def reject(value):
        raise ValueError("nonfinite artifact JSON: "+value)
    return json.loads(raw,parse_constant=reject)


def _finite(value):
    return type(value) in (int,float) and isfinite(value)


def _sigmoid(z):
    return float(1/(1+np.exp(-np.clip(z,-40,40))))


class ShadowPredictor:
    def __init__(self,models,frozen):
        if (models.get("contract")!="iv-ai-research-models-v1"
                or models.get("activation_allowed") is not False
                or models.get("feature_names")!=FEATURE_NAMES
                or models.get("encoded_names")!=list(ENCODED_NAMES)
                or frozen.get("contract")!="iv-ai-calibrated-research-v1"
                or frozen.get("activation_allowed") is not False
                or frozen.get("models_sha256")!=digest(models)):
            raise ValueError("incompatible shadow model binding")
        self.model_id=digest(frozen)
        self.predictors={}
        for symbol in SYMBOLS:
            for target in TARGETS:
                entry=frozen["selected"][symbol][target]["selected"]
                if entry is None:
                    continue
                method=entry["method"]
                cal=entry["calibrator"]
                if (not _finite(cal.get("slope")) or cal["slope"]<=0
                        or not _finite(cal.get("intercept"))):
                    raise ValueError("invalid shadow calibrator")
                if target==TARGETS[0] and entry.get("threshold") not in GRID:
                    raise ValueError("invalid shadow threshold")
                spec=models["models"][symbol][target][method]
                if method=="logistic":
                    arrays=[np.asarray(spec[k],dtype=float) for k in ("impute","mean","scale","coef")]
                    if (any(a.shape!=(len(ENCODED_NAMES),) or not np.isfinite(a).all() for a in arrays)
                            or np.any(arrays[2]<=0) or not _finite(spec["intercept"])):
                        raise ValueError("invalid logistic artifact")
                    model=(*arrays,spec["intercept"])
                elif method=="lightgbm":
                    text=spec["model_text"]
                    if hashlib.sha256(text.encode()).hexdigest()!=spec["sha256"]:
                        raise ValueError("shadow model text hash mismatch")
                    model=lgb.Booster(model_str=text)
                    if (model.feature_name()!=list(ENCODED_NAMES) or model.num_trees()!=spec["trees"]
                            or not 1<=model.num_trees()<=100):
                        raise ValueError("invalid shadow booster dimensions")
                else:
                    raise ValueError("unsupported shadow model")
                self.predictors[symbol,target]=(method,model,dict(cal),entry.get("threshold"))
        if not all((symbol,TARGETS[0]) in self.predictors for symbol in SYMBOLS):
            raise ValueError("both indices require selected risk models")

    def predict(self,payload):
        keys={"contract","underlying","expiry","session_date","setup_id",
              "source_ns","decision_ns","features","features_sha256"}
        if not isinstance(payload,dict) or set(payload)!=keys or payload["contract"]!="iv-ai-shadow-request-v1":
            raise ValueError("invalid shadow request schema")
        symbol=payload["underlying"]
        source,decision=payload["source_ns"],payload["decision_ns"]
        if (symbol not in SYMBOLS or not isinstance(payload["setup_id"],str)
                or not HEX.fullmatch(payload["setup_id"])
                or type(source) is not int or type(decision) is not int
                or not 0<source<=decision<2**63):
            raise ValueError("invalid shadow request identity")
        session=date.fromisoformat(payload["session_date"])
        expiry=date.fromisoformat(payload["expiry"])
        if (session.isoformat()!=payload["session_date"] or expiry.isoformat()!=payload["expiry"]
                or expiry<session or datetime.fromtimestamp(source//NS,IST).date()!=session
                or datetime.fromtimestamp(decision//NS,IST).date()!=session):
            raise ValueError("shadow session/expiry mismatch")
        features=payload["features"]
        if digest(features)!=payload["features_sha256"]:
            raise ValueError("shadow feature digest mismatch")
        vector=np.asarray(encode(features),dtype=np.float64)
        probabilities={}
        for target in TARGETS:
            item=self.predictors.get((symbol,target))
            if item is None:
                probabilities[target]=None
                continue
            method,model,cal,_=item
            if method=="logistic":
                impute,mean,scale,coef,intercept=model
                x=np.where(np.isnan(vector),impute,vector)
                raw=_sigmoid(((x-mean)/scale)@coef+intercept)
            else:
                raw=float(model.predict(vector.reshape(1,-1),num_threads=1)[0])
            if not isfinite(raw) or not 0<=raw<=1:
                raise ValueError("invalid shadow probability")
            raw=float(np.clip(raw,1e-6,1-1e-6))
            probabilities[target]=_sigmoid(cal["slope"]*np.log(raw/(1-raw))+cal["intercept"])
        risk=probabilities[TARGETS[0]]
        threshold=self.predictors[symbol,TARGETS[0]][3]
        return {**{k:payload[k] for k in keys-{"features","contract"}},
                "contract":"iv-ai-shadow-result-v1","model_id":self.model_id,
                "mode":"SHADOW_ONLY","signals_allowed":False,"activation_allowed":False,
                "probabilities":probabilities,"hypothetical_risk_veto":risk>threshold,
                "risk_threshold":threshold}


_predictor=None


def run_shadow(payload):
    global _predictor
    if _predictor is None:
        models=read_pinned(os.environ["IV_AI_MODELS_PATH"],os.environ["IV_AI_MODELS_SHA256"])
        frozen=read_pinned(os.environ["IV_AI_FROZEN_PATH"],os.environ["IV_AI_FROZEN_SHA256"])
        _predictor=ShadowPredictor(models,frozen)
    return _predictor.predict(payload)
