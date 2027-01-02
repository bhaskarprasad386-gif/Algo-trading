"""Generate deterministic synthetic-only detached inputs for the dashboard gate.

The fixed artificial session is not real historical market data. No live
application imports, sockets, credentials, or source market files.
"""
import argparse
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from contextlib import closing

DAY = date(2000, 1, 3)
INDICES = ("NIFTY", "BANKNIFTY")
NS = 10**9

def generate(root, full):
    if not root.is_absolute() or root.resolve(strict=True) != root or not root.is_dir() or any(root.iterdir()):
        raise ValueError("new empty detached fixture directory required")
    start, end = full.bounds(DAY)
    iv = root/"synthetic-iv.sqlite"
    futures = root/"synthetic-futures.sqlite"
    seq = options = spots = 0
    with closing(sqlite3.connect(iv)) as db, closing(sqlite3.connect(futures)) as fdb:
        db.execute("CREATE TABLE iv_option_observations ("+",".join(full.OPTION_COLUMNS)+",native_iv_capture_digest)")
        db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
        fdb.execute("CREATE TABLE data_catalog (source,timeframe,sequence,timestamp_ns,instrument,payload_json,payload_hash)")
        # Full 375 minutes, 5-second observable spot path for outcome/crossing
        # evidence, one native CE/PE roster and causal futures quote per minute.
        # The two synthetic movements are intentionally not performance claims.
        for seconds in range(0, (end-start)//NS, 5):
            now = start+seconds*NS
            minute=seconds//60
            for idx, symbol in enumerate(INDICES):
                base=25000. if idx == 0 else 60000.
                direction=1 if idx == 0 else -1
                # Keep the pre-signal spot flat, then observe a bounded move.
                spot=base*(1+direction*0.002*min(1,max(0,(seconds-18*60)/120)))
                db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",(symbol,now,now,spot))
                spots+=1
                if seconds%60:
                    continue
                expiry="2000-01-06" if idx==0 else "2000-01-27"
                step=50 if idx==0 else 100
                width=full.LIMITS[symbol]//2
                rows=[]
                for leg in range(full.LIMITS[symbol]):
                    side=("CE","PE")[leg%2]
                    strike=base+(leg//2-width//2)*step
                    momentum=minute==15 and strike==base and side==("CE" if idx==0 else "PE")
                    native_iv=10.4 if momentum else 10.
                    vol=100+minute*10+(100 if momentum else 0)
                    rows.append((symbol+str(leg),symbol,expiry,strike,side,now,now,now,spot,
                                 native_iv,"ANGEL_ONE",now,104 if momentum else 99,
                                 105 if momentum else 100,100,900 if momentum else 1000,now,vol,
                                 "WS_QUOTE",None))
                db.executemany("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in rows[0])+")",rows)
                options+=len(rows); seq+=1
                token=str(idx+1)
                payload=json.dumps(dict(underlying=symbol,instrument_type="future",token=token,exchange="NFO",segment="NFO",
                    expiry="2000-01-27",timestamp_ns=now,received_at_wall_ns=now,ltp=spot+10,
                    oi=1000+minute,volume=100+minute*10))
                fdb.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?,?)",("shared-index-runner","tick",seq,now,
                    "NFO:NFO:"+token,payload,sha256(payload.encode()).hexdigest()))
        db.execute("CREATE INDEX option_source ON iv_option_observations(source_timestamp_ns)")
        db.execute("CREATE INDEX option_contract ON iv_option_observations(underlying,expiry,token,source_timestamp_ns)")
        db.execute("CREATE INDEX spot_source ON iv_spot_observations(underlying,source_timestamp_ns)")
        fdb.execute("CREATE INDEX journal_source_time ON data_catalog(source,timeframe,timestamp_ns)")
        db.commit(); fdb.commit()
    assert (spots,options,seq)==(9000,18000,750)
    return {"synthetic_only":True,"date":DAY.isoformat(),"spots":spots,"options":options,"futures":seq,
            "session":{k:{"name":p.name,"sha256":sha256(p.read_bytes()).hexdigest()} for k,p in
                       (("iv",iv),("futures",futures))}}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--synthetic-only",action="store_true",required=True)
    p.add_argument("--output",required=True,type=Path)
    a=p.parse_args()
    from app.backtesting import iv_full_day
    print(json.dumps(generate(a.output,iv_full_day),sort_keys=True))

if __name__=="__main__":main()
