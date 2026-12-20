"""Evening cleanup for non-rostered shared index journals during natural downtime."""
import datetime as dt
import fcntl
import gzip
import hashlib
import os
import re
import sqlite3
import stat
import subprocess
import sys
from contextlib import closing, contextmanager
from pathlib import Path
from zoneinfo import ZoneInfo

BASE=Path('/opt/Algo-Trading/backend')
STATE=Path('/var/lib/algo-drive-snapshot')
OWNER=Path('/run/lock/algo-trading-feed.lock')
PREFIX='shared_index_observations'
REMOTE='gdrive:AlgoTrading-Historical/closed-journals-v1'
IST=ZoneInfo('Asia/Kolkata')
UNIT='algo-drive-retire'
PROGRAM=Path('/usr/local/sbin/algo-drive-retire.py')

def require(value,reason):
    if not value:
        raise RuntimeError(reason)

def file_id(p):
    s=p.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_nlink==1,'unsafe file')
    return s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns

def closed_identity(p):
    for suffix in ('-wal','-shm','-journal'):
        require(not os.path.lexists(str(p)+suffix),'SQLite sidecar present')
    sig=file_id(p)
    for proc in Path('/proc').glob('[0-9]*'):
        try:
            for fd in (proc/'fd').iterdir():
                try:
                    s=fd.stat()
                    require((s.st_dev,s.st_ino)!=sig[:2],'open by PID '+proc.name)
                except FileNotFoundError:
                    pass
        except (FileNotFoundError,ProcessLookupError):
            pass
    return sig

def ro(p,immutable=False):
    file_id(p)
    db=sqlite3.connect(p.as_uri()+'?mode=ro'+('&immutable=1' if immutable else ''),uri=True,timeout=.2)
    db.execute('pragma trusted_schema=off')
    db.execute('pragma query_only=on')
    return closing(db)


# Both systemd workers run as standalone python -I scripts. Keep the embedded
# calendar in sync with backtesting/nse_*_holidays.py via test_archive_days.
CLOSED = frozenset("""
    2025-02-26 2025-03-14 2025-03-31 2025-04-10 2025-04-14 2025-04-18
    2025-05-01 2025-08-15 2025-08-27 2025-10-02 2025-10-21 2025-10-22
    2025-11-05 2025-12-25 2026-01-26 2026-03-03 2026-03-26 2026-03-31
    2026-04-03 2026-04-14 2026-05-01 2026-05-28 2026-06-26 2026-09-14
    2026-10-02 2026-10-20 2026-11-10 2026-11-24 2026-12-25
""".split())
SPECIAL = ('2025-10-21', '2026-11-08')


def skip_closed(p):
    day = dt.datetime.strptime(p.stem[-10:], '%Y_%m_%d').date()
    key = day.isoformat()
    if key in SPECIAL:
        return False
    if day.weekday() >= 5 or key in CLOSED:
        print('SKIP_CLOSED_SESSION', p.name, flush=True)
        return True
    if day.year not in (2025, 2026):
        print('CALENDAR_REVIEW_RAW_ONLY', p.name, flush=True)
    return False

def inventory():
    today=dt.datetime.now(IST).date()
    found=[]
    for p in BASE.glob(PREFIX+'_????_??_??.sqlite3'):
        require(re.fullmatch(PREFIX+r'_\d{4}_\d{2}_\d{2}\.sqlite3',p.name),'unexpected name')
        day=dt.datetime.strptime(p.stem[-10:],'%Y_%m_%d').date()
        require(day<=today,'future shard')
        file_id(p)
        if not skip_closed(p):
            found.append(p)
    return sorted(found,reverse=True)

def controls(high):
    with ro(BASE/(PREFIX+'_arrival_sequence.sqlite3')) as db:
        tables={r[0] for r in db.execute("select name from sqlite_master where type='table'")}
        require(tables=={'arrival_sequence','arrival_stream_identity'},'roster or unknown ledger schema')
        stream=db.execute('select stream_id from arrival_stream_identity where singleton=1').fetchone()[0]
        require(re.fullmatch('[0-9a-f]{32}',stream),'stream identity')
        tail=db.execute("select last_sequence from arrival_sequence where source='shared-index-runner' and timeframe='tick'").fetchone()[0]
        require(type(tail)==int and tail>high,'ledger behind')
    cps=list(BASE.glob(PREFIX+'*.consumer-checkpoints.sqlite3'))
    require(len(cps)==1,'ambiguous checkpoints')
    with ro(cps[0]) as db:
        rows=db.execute('select consumer_name,sequence from shared_index_consumer_checkpoints order by consumer_name').fetchall()
        require(len(rows)>=2 and all(type(n)==int and high<=n<=tail for _,n in rows),'checkpoint behind')
    return stream,tuple(k for k,_ in rows)

def window():
    require(16<=dt.datetime.now(IST).hour<22,'outside evening window')

def inactive():
    result=subprocess.check_output(['systemctl','show','algo-trading.service','-p','ActiveState','--value'],text=True).strip()
    require(result=='inactive','backend active or not cleanly stopped')

@contextmanager
def exclusive():
    window()
    inactive()
    with OWNER.open('rb') as f:
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        require(file_id(OWNER)[:2]==(os.fstat(f.fileno()).st_dev,os.fstat(f.fileno()).st_ino),'lease replaced')
        inactive()
        yield

def verify_remote(p,key,size,sha):
    cmd=['/usr/bin/setpriv','--reuid=algo-archive','--regid=algo-archive','--clear-groups',
         '/usr/bin/rclone','--config','/var/lib/algo-drive-archive/rclone.conf','--timeout','60s','--retries','1']
    # Upload only standalone, closed SQLite files. Never overwrite an object.
    with p.open('rb') as src,subprocess.Popen(cmd+['rcat',key],stdin=subprocess.PIPE) as proc:
        with proc.stdin as pipe,gzip.GzipFile(fileobj=pipe,mode='wb',compresslevel=1) as out:
            while chunk:=src.read(1024**2):
                out.write(chunk)
        require(proc.wait()==0,'upload failed')
    h=hashlib.sha256()
    total=0
    with subprocess.Popen(cmd+['cat',key],stdout=subprocess.PIPE) as proc:
        with proc.stdout as pipe,gzip.GzipFile(fileobj=pipe) as data:
            while chunk:=data.read(1024**2):
                total+=len(chunk)
                require(total<=size,'oversized restore')
                h.update(chunk)
        require(proc.wait()==0 and total==size and h.hexdigest()==sha,'restore mismatch')

def retire(p,latest,db):
    if skip_closed(p) or skip_closed(latest):
        return
    with exclusive():
        sig=closed_identity(p)
        require(inventory()[:1]==[latest] and p.name<latest.name,'keep newest')
        with ro(latest) as newer:
            require(newer.execute("select 1 from data_catalog where source='shared-index-runner' and timeframe='tick' limit 1").fetchone(),'empty latest')
        with ro(p,True) as src:
            require(src.execute('pragma integrity_check(1)').fetchone()==('ok',),'integrity')
            n,high,valid=src.execute("""select count(*),max(sequence),sum(case when
                source='shared-index-runner' and timeframe='tick' and typeof(sequence)='integer'
                and sequence>0 then 1 else 0 end) from data_catalog""").fetchone()
            require(n and n==valid,'empty or mixed shard')
        ctrl=controls(high)
        require(closed_identity(p)==sig,'changed during audit')
    with p.open('rb') as src:
        sha=hashlib.file_digest(src,'sha256').hexdigest()
    key=f'{REMOTE}/{ctrl[0]}/{p.name}/{sha}-{os.urandom(12).hex()}.gz'
    verify_remote(p,key,sig[2],sha)
    with exclusive():
        require(controls(high)==ctrl and inventory()[:1]==[latest],'controls changed')
        require(closed_identity(p)==sig,'source changed')
        with db:
            db.execute('insert into retirement values(?,?,?,?,?,?,?,?)',
                       (key,p.name,repr(sig),sha,n,high,dt.datetime.now(IST).isoformat(),'VERIFIED'))
        window()
        inactive()
        require(closed_identity(p)==sig,'final identity check')
        p.unlink()
        fd=os.open(BASE,os.O_DIRECTORY|os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        with db:
            db.execute("update retirement set status='RETIRED' where remote=?",(key,))
        print('RETIRED',p.name,n,sha)

def run():
    window()
    with (STATE/'worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        paths=inventory()
        if len(paths)<2:
            print('NO_OLDER_SHARD')
            return
        with closing(sqlite3.connect(STATE/'retirement.sqlite3')) as db:
            db.execute('pragma synchronous=FULL')
            db.execute('create table if not exists retirement(remote text primary key,name,identity,sha256,records,high,verified_at,status)')
            require(not db.execute("select 1 from retirement where status='VERIFIED'").fetchone(),'interrupted retirement: review evidence')
            for p in reversed(paths[1:]):
                retire(p,paths[0],db)

def install():
    units=Path('/etc/systemd/system')
    files={PROGRAM:Path(__file__).read_bytes(),units/(UNIT+'.service'):b'[Unit]\nDescription=Verified older shared index retirement during existing downtime\nAfter=network-online.target\n[Service]\nType=oneshot\nExecStart=/usr/bin/python3 -I /usr/local/sbin/algo-drive-retire.py run\nStateDirectory=algo-drive-snapshot\nStateDirectoryMode=0700\nProtectSystem=strict\nReadWritePaths=/opt/Algo-Trading/backend /var/lib/algo-drive-archive\nProtectHome=yes\nPrivateTmp=yes\nNoNewPrivileges=yes\nUMask=0077\nNice=19\nIOSchedulingClass=idle\nCPUQuota=20%\nMemoryMax=384M\nTimeoutStartSec=90min\n',units/(UNIT+'.timer'):b'[Unit]\nDescription=Check for clean offline archive window\n[Timer]\nOnCalendar=*-*-* 18:30:00 Asia/Kolkata\nOnCalendar=*-*-* 21:30:00 Asia/Kolkata\nPersistent=false\n[Install]\nWantedBy=timers.target\n'}
    for p,data in files.items():
        require(not p.is_symlink() and (not p.exists() or p.read_bytes()==data),'conflicting installation')
    for p,data in files.items():
        if not p.exists():
            with p.open('xb') as out:
                out.write(data)
            p.chmod(0o644)
    subprocess.run(['systemctl','daemon-reload'],check=True)
    print('INSTALLED_ONLY',UNIT)

if __name__=='__main__':
    if sys.argv[1:]==['run']:
        run()
    elif sys.argv[1:]==['install']:
        install()
    else:
        raise SystemExit('expected run or install')
