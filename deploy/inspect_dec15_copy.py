"""Read-only audit of the small 15 December snapshot. No cleanup actions."""
import datetime as dt
import gzip, hashlib, os, re, sqlite3, subprocess, tempfile
from pathlib import Path
from contextlib import closing
from zoneinfo import ZoneInfo
base = Path('/opt/Algo-Trading/backend')
state = Path('/var/lib/algo-drive-snapshot')
prefix = 'shared_index_observations'
name = prefix+'_2026_12_15.sqlite3'
def ro(p):
    if p.is_symlink() or not p.is_file():
        raise ValueError('missing or unsafe '+p.name)
    db=sqlite3.connect(p.as_uri()+'?mode=ro',uri=True,timeout=.3)
    db.execute('pragma query_only=ON')
    db.execute('pragma trusted_schema=OFF')
    return closing(db)
def check():
    with ro(state/'evidence.sqlite3') as db:
        receipt=db.execute("SELECT sha256,records,remote FROM copies WHERE name=? AND stamp NOT LIKE 'point-in-time:%' ORDER BY verified_at DESC LIMIT 1",(name,)).fetchone()
    if not receipt:
        raise SystemExit('NO_STABLE_EVIDENCE')
    sha,count,key=receipt
    root='gdrive:AlgoTrading-Historical/online-snapshots-v1/'+name+'/'
    if not re.fullmatch('[a-f0-9]{64}',sha) or not re.fullmatch(re.escape(root+sha)+r'-[0-9a-f]{16}\.sqlite3\.gz',key):
        raise SystemExit('INVALID_REMOTE')
    with tempfile.TemporaryDirectory() as tmp:
        path=Path(tmp)/'restored.sqlite3'
        cmd=['/usr/bin/setpriv','--reuid=algo-archive','--regid=algo-archive','--clear-groups','/usr/bin/rclone','--config','/var/lib/algo-drive-archive/rclone.conf','cat',key,'--retries','1','--timeout','30s']
        with subprocess.Popen(cmd,stdout=subprocess.PIPE) as proc:
            with proc.stdout as stream,gzip.GzipFile(fileobj=stream) as data:
                raw=data.read(8*1024**2+1)
            if proc.wait() or len(raw)>8*1024**2 or hashlib.sha256(raw).hexdigest()!=sha:
                raise SystemExit('RESTORE_FAILED')
        path.write_bytes(raw)
        with ro(path) as db:
            if db.execute('pragma integrity_check(1)').fetchone()!=('ok',):
                raise SystemExit('SQLITE_FAILED')
            rows=db.execute("SELECT sequence,timestamp_ns,payload_hash FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick' ORDER BY sequence").fetchall()
            if len(rows)!=count or not rows:
                raise SystemExit('COUNT_MISMATCH')
            print('RESTORE_OK',len(rows),'total_rows',db.execute('SELECT COUNT(*) FROM data_catalog').fetchone()[0])
            for ts in sorted({min(r[1] for r in rows),max(r[1] for r in rows)}):
                print('OBSERVED_IST',dt.datetime.fromtimestamp(ts/1e9,ZoneInfo('Asia/Kolkata')).isoformat())
    p=base/name
    if sum(x.stat().st_size for x in [p,Path(str(p)+'-wal')] if x.exists())<8*1024**2:
        with ro(p) as db:
            local=db.execute("SELECT sequence,timestamp_ns,payload_hash FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick' ORDER BY sequence").fetchall()
            print('LOCAL_INDEX_MATCH',local==rows)
    high=max(r[0] for r in rows)
    with ro(base/(prefix+'_arrival_sequence.sqlite3')) as db:
        print('SHARD_MAX',high,'LEDGER',db.execute("SELECT last_sequence FROM arrival_sequence WHERE source='shared-index-runner' AND timeframe='tick'").fetchone())
    cps=list(base.glob(prefix+'*.consumer-checkpoints.sqlite3'))
    if not cps:
        print('NO_CHECKPOINT_DATABASE')
    for cp in cps:
        with ro(cp) as db:
            print('CHECKPOINTS count/min/behind',db.execute("SELECT count(*),min(sequence),sum(sequence<?) FROM shared_index_consumer_checkpoints",(high,)).fetchone())
    opened=set()
    for fd in Path('/proc').glob('[0-9]*/fd/*'):
        try:
            if os.readlink(fd) in {str(p)+suffix for suffix in ('','-shm','-wal','-journal')}:
                opened.add(fd.parts[2])
        except OSError:
            pass
    print('OPEN_PIDS',sorted(opened),'NO_DELETION')
if __name__=='__main__':
    check()
