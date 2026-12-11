"""Synthetic detached journal replay benchmark; never touches production files.

Run from backend: PYTHONPATH=. python benchmarks/positioning_replay.py
"""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import process_time
import resource

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.scanner.short_covering_long_unwinding.offline_replay import run
from benchmarks.positioning_burst import row, SYMBOLS, KINDS


def main():
    with TemporaryDirectory() as tmp:
        path=Path(tmp)/"synthetic.sqlite3"
        catalog=HistoricalCatalog(str(path))
        seq=0
        batch=[]
        try:
            for i in range(5000):
                for symbol in SYMBOLS:
                    for kind in KINDS:
                        r=row(symbol,kind,i)
                        seq+=1
                        segment="CM" if kind=="index" else "FO"
                        token=f"{symbol}-{kind}"
                        identity=f"NSE:{segment}:{token}"
                        payload={"exchange":"NSE","segment":segment,"token":token,
                                 "underlying":symbol,"instrument_type":kind,"timestamp_ns":r["canonical_ns"],
                                 "exchange_timestamp_ns":r["timestamp_ns"],"received_at_wall_ns":r["received_ns"],
                                 "provider_session_id":r["session"],"provider_sequence_number":seq,
                                 "expiry":r["expiry"],"ltp":r["price"],
                                 **{k:r[k] for k in ("bid","ask","bid_qty","ask_qty","volume","oi")}}
                        batch.append(HistoricalRecord("shared-index-runner",identity,"tick",
                                                      r["canonical_ns"],payload,seq))
                        if len(batch)==500:
                            catalog.ingest(batch);batch.clear()
            if batch:catalog.ingest(batch)
        finally:
            catalog.close()
        start=process_time()
        report=run([path],max_rows=seq)
        cpu_ms=round((process_time()-start)*1000,2)
        consumed=sum(lane.get("consumed",0) for lane in report["lanes"])
        assert report["input"]["rows"]==consumed==seq==20_000
        assert report["input"]["sequence_gaps"]==0 and not report["input"]["truncated"]
        assert report["notification_faults"]==0 and report["outcome_capacity_censored"]==0
        print(json.dumps({"synthetic":True,"rows":seq,"consumed":consumed,"cpu_ms":cpu_ms,
                          "process_peak_rss_kib_including_fixture_setup":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                          "truncated":False,"live_runtime_changed":False}))


if __name__=="__main__":
    main()
