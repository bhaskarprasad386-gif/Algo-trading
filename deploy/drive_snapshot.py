"""Supplemental online copies only. Never seal, retire or modify recorder files."""
import datetime as dt
import gzip
import hashlib
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from zoneinfo import ZoneInfo

BASE = Path('/opt/Algo-Trading/backend')
STATE = Path('/var/lib/algo-drive-snapshot')
CONFIG = '/var/lib/algo-drive-archive/rclone.conf'
REMOTE = 'gdrive:AlgoTrading-Historical/online-snapshots-v1'
IST = ZoneInfo('Asia/Kolkata')
UNIT = 'algo-drive-snapshot'
PROGRAM = Path('/usr/local/sbin/algo-drive-snapshot.py')
SERVICE = """[Unit]
Description=Read-only index journal snapshots with Drive readback
After=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -I /usr/local/sbin/algo-drive-snapshot.py run
StateDirectory=algo-drive-snapshot
StateDirectoryMode=0700
ReadWritePaths=/var/lib/algo-drive-archive
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
NoNewPrivileges=yes
UMask=0077
Nice=15
IOSchedulingClass=idle
CPUQuota=25%
MemoryMax=384M
TasksMax=48
TimeoutStartSec=2h
"""
TIMER = """[Unit]
Description=Evening index snapshots and retry

[Timer]
OnCalendar=*-*-* 16:15:00 Asia/Kolkata
OnCalendar=*-*-* 20:15:00 Asia/Kolkata
Persistent=false

[Install]
WantedBy=timers.target
"""

def sources():
    for p in sorted(BASE.glob('shared_index_observations_????_??_??.sqlite3'), reverse=True):
        if not re.fullmatch(r'shared_index_observations_\d{4}_\d{2}_\d{2}\.sqlite3', p.name):
            continue
        if p.is_symlink() or not p.is_file():
            raise ValueError('unsafe shard')
        for suffix in ('-wal','-shm','-journal'):
            if Path(str(p)+suffix).is_symlink():
                raise ValueError('unsafe sidecar')
        yield p

def signature(p):
    def stamp(path):
        try:
            s = path.stat()
            return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
        except FileNotFoundError:
            return None
    return repr((stamp(p),stamp(Path(str(p)+'-wal')),stamp(Path(str(p)+'-journal'))))

def digest(p):
    with p.open('rb') as f:
        return hashlib.file_digest(f,'sha256').hexdigest()

def transfer(blob,key):
    cmd = ['/usr/bin/setpriv','--reuid=algo-archive','--regid=algo-archive','--clear-groups',
           '/usr/bin/rclone','--config',CONFIG,'--retries','3','--timeout','90s']
    # Only the compressed snapshot crosses the privilege boundary.
    with blob.open('rb') as f:
        subprocess.run(cmd+['rcat',key,'--size',str(blob.stat().st_size)],stdin=f,check=True)
    with subprocess.Popen(cmd+['cat',key],stdout=subprocess.PIPE) as proc:
        with proc.stdout as stream, gzip.GzipFile(fileobj=stream) as data:
            h = hashlib.sha256()
            total = 0
            while chunk := data.read(1024*1024):
                h.update(chunk)
                total += len(chunk)
        if proc.wait():
            raise RuntimeError('download failed')
    return total,h.hexdigest()

def snapshot(p,db):
    stamp = signature(p)
    if db.execute('SELECT 1 FROM copies WHERE name=? AND stamp=?',(p.name,stamp)).fetchone():
        print('PREVIOUSLY_VERIFIED',p.name)
        return
    with tempfile.TemporaryDirectory(dir=STATE) as folder:
        raw = Path(folder)/'snapshot.sqlite3'
        blob = Path(folder)/'snapshot.gz'
        with closing(sqlite3.connect(p.as_uri()+'?mode=ro',uri=True,timeout=1)) as src:
            src.execute('PRAGMA query_only=ON')
            src.execute('PRAGMA trusted_schema=OFF')
            pages = src.execute('PRAGMA page_count').fetchone()[0]
            size = pages*src.execute('PRAGMA page_size').fetchone()[0]
            if shutil.disk_usage(STATE).free < size*2.05+3*1024**3:
                raise OSError('insufficient staging space')
            with closing(sqlite3.connect(raw)) as dst:
                src.backup(dst,pages=256,sleep=.1)
                dst.execute('PRAGMA trusted_schema=OFF')
                dst.execute('PRAGMA journal_mode=DELETE')
                if dst.execute('PRAGMA quick_check(1)').fetchone()!=('ok',):
                    raise ValueError('integrity check failed')
                if not dst.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='data_catalog'").fetchone():
                    raise ValueError('missing data_catalog')
                rows = dst.execute("SELECT count(*) FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick'").fetchone()[0]
                if not rows:
                    raise ValueError('empty index journal')
        if signature(p)!=stamp:
            raise ValueError('source changed during snapshot')
        sha = digest(raw)
        with raw.open('rb') as f, gzip.open(blob,'wb',compresslevel=1) as out:
            shutil.copyfileobj(f,out,1024*1024)
        key = f'{REMOTE}/{p.name}/{sha}-{os.urandom(8).hex()}.sqlite3.gz'
        if transfer(blob,key)!=(raw.stat().st_size,sha):
            raise ValueError('readback mismatch')
        if signature(p)!=stamp:
            raise ValueError('source changed during verification')
        with db:
            db.execute('INSERT INTO copies VALUES(?,?,?,?,?,?)',
                       (p.name,stamp,sha,rows,key,dt.datetime.now(IST).isoformat()))
        print('SNAPSHOT_READBACK_VERIFIED',p.name,rows,sha,flush=True)

def run():
    now = dt.datetime.now(IST)
    if not 16 <= now.hour <= 21:
        raise SystemExit('Outside evening window')
    paths = list(sources())
    if not paths:
        raise SystemExit('No journals found')
    failed = False
    with closing(sqlite3.connect(STATE/'evidence.sqlite3')) as db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('CREATE TABLE IF NOT EXISTS copies(name,stamp,sha256,records,remote,verified_at,PRIMARY KEY(name,stamp))')
        for p in paths:
            try:
                snapshot(p,db)
            except Exception as exc:
                print('UNVERIFIED',p.name,str(exc),flush=True)
                failed = True
    if failed:
        raise SystemExit(1)

def install():
    import pwd
    account = pwd.getpwnam('algo-archive')
    config = Path(CONFIG)
    if config.is_symlink() or config.stat().st_uid!=account.pw_uid or config.stat().st_mode & 0o077:
        raise SystemExit('Check private rclone config permissions')
    paths = list(sources())
    if not paths:
        raise SystemExit('No journals')
    for p in paths:
        wal = Path(str(p)+'-wal')
        print(p.name,'bytes',p.stat().st_size,'WAL bytes',wal.stat().st_size if wal.exists() else 0)
    units = Path('/etc/systemd/system')
    files = {PROGRAM:Path(__file__).read_bytes(),units/(UNIT+'.service'):SERVICE.encode(),units/(UNIT+'.timer'):TIMER.encode()}
    for path,content in files.items():
        if path.is_symlink() or (path.exists() and path.read_bytes()!=content):
            raise SystemExit('Existing installation differs: '+str(path))
    for path,content in files.items():
        if not path.exists():
            with path.open('xb') as out:
                out.write(content)
            path.chmod(0o644)
    subprocess.run(['systemctl','daemon-reload'],check=True)
    subprocess.run(['systemctl','enable','--now',UNIT+'.timer'],check=True)
    subprocess.run(['systemctl','list-timers',UNIT+'.timer','--no-pager'],check=True)

if __name__=='__main__':
    if sys.argv[1:]==['install']:
        install()
    elif sys.argv[1:]==['run']:
        run()
    else:
        raise SystemExit('Expected install or run')
