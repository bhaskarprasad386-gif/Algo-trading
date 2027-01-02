"""Bounded synthetic-only full-day fixture and reader workload.

Shared by the development benchmark and the manually qualified replay worker.
No evaluator, real date selection, production paths, network or services.
"""
from contextlib import closing
from datetime import date
from hashlib import sha256
import json
import resource
import sqlite3
from time import perf_counter, process_time
from types import SimpleNamespace

from app.backtesting import iv_full_day as full

def benchmark(cadence,work):
    if type(cadence) is not int or cadence not in (1,2,5,10,30,60):
        raise ValueError("unsupported synthetic cadence")
    if not work.is_dir() or any(work.iterdir()):
        raise ValueError("synthetic benchmark requires a newly created empty scratch directory")
    day=date(2000,1,3)
    start,end=full.bounds(day)
    iv=work/"synthetic_iv.sqlite"
    journal=work/"synthetic_futures.sqlite"
    generation=perf_counter()
    with closing(sqlite3.connect(iv)) as db, closing(sqlite3.connect(journal)) as fdb:
        db.execute("CREATE TABLE iv_option_observations ("+",".join(full.OPTION_COLUMNS)+",native_iv_capture_digest)")
        db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
        fdb.execute("CREATE TABLE data_catalog (source,timeframe,sequence,timestamp_ns,instrument,payload_json,payload_hash)")
        seq=0
        option_count=0
        for seconds in range(0,(end-start)//full.NS,cadence):
            now=start+seconds*full.NS
            iv_stamp=start+(seconds//30)*30*full.NS
            oi_stamp=start+(seconds//300)*300*full.NS
            for idx,symbol in enumerate(full.SYMBOLS):
                price=10000.+idx*10000
                expiry="2000-01-06" if idx==0 else "2000-01-27"
                db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",(symbol,now,now,price))
                rows=[(symbol+str(leg),symbol,expiry,price+(leg//2)*50,("CE","PE")[leg%2],
                       now,now,now,price,10.0,"ANGEL_ONE",iv_stamp,10,11,10.5,
                       1000,oi_stamp,100+seconds,"WS_QUOTE",None)
                      for leg in range(full.LIMITS[symbol])]
                db.executemany("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in rows[0])+")",rows)
                option_count+=len(rows)
                seq+=1
                token=str(idx+1)
                payload=json.dumps(dict(underlying=symbol,instrument_type="future",token=token,
                    exchange="NFO",segment="NFO",expiry="2000-01-27",timestamp_ns=now,
                    received_at_wall_ns=now,ltp=price+10,oi=1000,volume=100+seconds))
                fdb.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)",
                    ("shared-index-runner","tick",seq,now,"NFO:NFO:"+token,payload,sha256(payload.encode()).hexdigest()))
        # Source-like indexes, deliberately no synthetic sample-time index:
        # the real persisted option table is indexed by source timestamp.
        db.execute("CREATE INDEX option_source ON iv_option_observations(source_timestamp_ns)")
        db.execute("CREATE INDEX option_contract ON iv_option_observations(underlying,expiry,token,source_timestamp_ns)")
        db.execute("CREATE INDEX spot_source ON iv_spot_observations(underlying,source_timestamp_ns)")
        fdb.execute("CREATE INDEX journal_source_time ON data_catalog(source,timeframe,timestamp_ns)")
        db.commit(); fdb.commit()
    generated=perf_counter()-generation
    source_bytes=iv.stat().st_size+journal.stat().st_size
    args=SimpleNamespace(session=day,execute=False,allow_partial=False,move_bps=None)
    wall,cpu=perf_counter(),process_time()
    report=full.run_saved(args,iv,journal,full.SYMBOLS)
    elapsed=perf_counter()-wall
    cpu_elapsed=process_time()-cpu
    if report["coverage_errors"] or report["coverage"]["rows"]!=option_count or report["coverage"]["futures_rows"]!=seq:
        raise RuntimeError("synthetic full-session coverage/accounting mismatch")
    frame_count=sum(r["frames"] for r in report["coverage"]["indices"].values())
    by_index=report["coverage"]["indices"]
    spot_count=sum(r["data_quality"]["counts"].get("spot_rows",0) for r in by_index.values())
    expected_per_index=(end-start)//full.NS//cadence
    if (frame_count!=seq or spot_count!=seq or set(by_index)!=set(full.SYMBOLS)
            or any(r["frames"]!=expected_per_index or
                   r["data_quality"]["covered_minutes"]["joint_same_minute"]!=375
                   for r in by_index.values())):
        raise RuntimeError("synthetic full-session frame accounting mismatch")
    gate=report["execution_readiness"]
    if (report["signals"] or report["runtime_parity"] or gate["blockers"]
            or gate["status"]!="ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION"
            or gate["authorizes_execution"] is not False):
        raise RuntimeError("synthetic reader incorrectly executed evaluator, claimed parity or failed admission")
    return {"contract":"iv-replay-synthetic-reader-benchmark-v1","synthetic_only":True,
            "cadence_seconds":cadence,"indices":list(full.SYMBOLS),
            "option_rows":option_count,"futures_rows":seq,"spot_rows":spot_count,
            "frames":frame_count,
            "minute_buckets_per_index":375,"source_bytes":source_bytes,
            "fixture_generation_seconds":round(generated,3),"reader_wall_seconds":round(elapsed,3),
            "reader_cpu_seconds":round(cpu_elapsed,3),
            "process_peak_rss_bytes_including_fixture":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
            "option_rows_per_second":round(option_count/elapsed,1),
            "actual_archive_or_vps_certified":False,"live_latency_measured":False,"evaluator_executed":False}
