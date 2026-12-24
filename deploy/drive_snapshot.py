"""Supplemental online copies only. Never seal, retire or modify recorder files."""
import datetime as dt
import gzip
import time
import fcntl
import hashlib
import json
import stat
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager
from zoneinfo import ZoneInfo

BASE = Path('/opt/Algo-Trading/backend')
STATE = Path('/var/lib/algo-drive-snapshot')
CONFIG = '/var/lib/algo-drive-archive/rclone.conf'
REMOTE = 'gdrive:AlgoTrading-Historical/online-snapshots-v1'
PHYSICAL_REMOTE = 'gdrive:AlgoTrading-Historical/physical-snapshots-v1'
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

def snapshot(p,db,*,online=False,limited=False):
    stamp = signature(p)
    if online:
        stamp = 'point-in-time:' + dt.datetime.now(IST).isoformat()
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
                if (online or limited) and size > 512*1024**2:
                    raise ValueError('over 512 MiB, defer to evening')
                deadline = time.monotonic() + (15 if online or limited else 1800)
                def progress(status,remaining,total):
                    if time.monotonic() > deadline:
                        raise TimeoutError('snapshot read deadline')
                if online:
                    # Freeze one WAL read view only for the local copy.
                    if src.execute('PRAGMA journal_mode').fetchone()[0]!='wal':
                        raise ValueError('online snapshot requires WAL')
                    src.execute('BEGIN')
                    src.execute('SELECT count(*) FROM sqlite_master').fetchone()
                try:
                    src.backup(dst,pages=128,progress=progress,sleep=.05)
                finally:
                    src.rollback()
                dst.execute('PRAGMA trusted_schema=OFF')
                dst.execute('PRAGMA journal_mode=DELETE')
                if dst.execute('PRAGMA quick_check(1)').fetchone()!=('ok',):
                    raise ValueError('integrity check failed')
                if not dst.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='data_catalog'").fetchone():
                    raise ValueError('missing data_catalog')
                rows = dst.execute("SELECT count(*) FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick'").fetchone()[0]
                if not rows:
                    raise ValueError('empty index journal')
        if not online and signature(p)!=stamp:
            raise ValueError('source changed during snapshot')
        sha = digest(raw)
        with raw.open('rb') as f, gzip.open(blob,'wb',compresslevel=1) as out:
            shutil.copyfileobj(f,out,1024*1024)
        key = f'{REMOTE}/{p.name}/{sha}-{os.urandom(8).hex()}.sqlite3.gz'
        if transfer(blob,key)!=(raw.stat().st_size,sha):
            raise ValueError('readback mismatch')
        if not online and signature(p)!=stamp:
            raise ValueError('source changed during verification')
        with db:
            db.execute('INSERT INTO copies VALUES(?,?,?,?,?,?)',
                       (p.name,stamp,sha,rows,key,dt.datetime.now(IST).isoformat()))
        print('POINT_IN_TIME_VERIFIED' if online else 'SNAPSHOT_READBACK_VERIFIED',p.name,rows,sha,flush=True)

def physical_identity(p):
    """Capture the physical DB and WAL identities; reject unsafe files/hot journals."""
    stamps = {}
    for suffix in ('', '-wal', '-journal'):
        path = Path(str(p)+suffix)
        try:
            st = path.lstat()
        except FileNotFoundError:
            if not suffix:
                raise
            continue
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
            raise ValueError('unsafe physical component')
        if suffix == '-journal':
            raise ValueError('rollback journal present')
        stamps[suffix] = [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns]
    return stamps


def stream_command():
    return ['/usr/bin/setpriv','--reuid=algo-archive','--regid=algo-archive','--clear-groups',
            '/usr/bin/rclone','--config',CONFIG,'--retries','1','--timeout','90s',
            '--buffer-size','4M','--streaming-upload-cutoff','8M','--drive-chunk-size','8M']


def ensure_identity(p, expected):
    if physical_identity(p) != expected:
        raise ValueError('physical source changed')


ZSTD = '/usr/bin/zstd'


@contextmanager
def compression_pipe(pipe, key, *, decode=False):
    if key.endswith('.gz'):
        opts = {} if decode else dict(compresslevel=1,mtime=0)
        with gzip.GzipFile(fileobj=pipe,mode='rb' if decode else 'wb',**opts) as stream:
            yield stream
        return
    if not key.endswith('.zst'):
        raise ValueError('unexpected compression')
    cmd = [ZSTD,'-q','-c','-T1'] + (['-d','-M32MB'] if decode else ['-3','--check'])
    with subprocess.Popen(cmd,stdin=pipe if decode else subprocess.PIPE,
                          stdout=subprocess.PIPE if decode else pipe) as proc:
        try:
            with (proc.stdout if decode else proc.stdin) as stream:
                yield stream
            if proc.wait():
                raise ValueError('zstd verification failed')
        except BaseException:
            proc.kill()
            raise


def guard_snapshot_anonymous_memory(cgroup_root=Path('/sys/fs/cgroup')):
    """Fail closed on high anonymous memory, not reclaimable file cache.

    A memory.current-only check would falsely reject large streaming backups
    because the kernel charges reclaimable filesystem page cache to the unit.
    """
    stat_path = cgroup_root / 'memory.stat'
    max_path = cgroup_root / 'memory.max'
    if not stat_path.exists() or not max_path.exists():
        return
    limit = max_path.read_text().strip()
    if limit == 'max':
        return
    maximum = int(limit)
    stats = dict(line.split() for line in stat_path.read_text().splitlines()
                 if len(line.split()) == 2)
    anonymous = int(stats.get('anon', '0'))
    if maximum > 0 and anonymous >= maximum * 3 // 4:
        raise MemoryError('snapshot anonymous memory exceeds 75 percent of cgroup limit')


def upload_rate_limit_bytes_per_second():
    """Optional per-component source-read cap; disabled by default.

    Set ALGO_SNAPSHOT_MAX_READ_MIB_S to a positive integer for live-safe
    bandwidth sharing. Invalid values fail closed rather than silently
    removing an operator-requested limit.
    """
    raw = os.environ.get('ALGO_SNAPSHOT_MAX_READ_MIB_S', '0')
    if not re.fullmatch(r'[0-9]{1,4}', raw):
        raise ValueError('invalid ALGO_SNAPSHOT_MAX_READ_MIB_S')
    mib = int(raw)
    return mib * 1024 * 1024


def throttle_source_read(total, started, bytes_per_second):
    """Bound average source-read throughput without retaining extra data."""
    if bytes_per_second:
        target_elapsed = total / bytes_per_second
        remaining = target_elapsed - (time.monotonic() - started)
        if remaining > 0:
            time.sleep(remaining)


def stream_component(path,key,expected):
    """Compress to the pipe, hash exact source bytes, and hash decompressed cloud bytes."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd,'rb') as src:
        def check_fd():
            st = os.fstat(src.fileno())
            if [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns] != expected:
                raise ValueError('component changed')
        check_fd()
        sha = hashlib.sha256()
        total = 0
        started = time.monotonic()
        max_read_bytes_per_second = upload_rate_limit_bytes_per_second()
        last_progress = started
        print('PHYSICAL_UPLOAD_STARTED',path.name,'bytes',expected[2],flush=True)
        with subprocess.Popen(stream_command()+['rcat',key],stdin=subprocess.PIPE) as proc:
            try:
                with proc.stdin as pipe, compression_pipe(pipe,key) as out:
                    while chunk := src.read(1024*1024):
                        total += len(chunk)
                        if total > expected[2]:
                            raise ValueError('component grew')
                        sha.update(chunk)
                        out.write(chunk)
                        throttle_source_read(total, started, max_read_bytes_per_second)
                        now = time.monotonic()
                        if now - last_progress >= 30:
                            print('PHYSICAL_UPLOAD_PROGRESS',path.name,'bytes',total,
                                  'of',expected[2],'elapsed_seconds',round(now-started,1),flush=True)
                            last_progress = now
                if proc.wait():
                    raise ConnectionError('physical upload transport failed')
            except BaseException:
                proc.kill()
                raise
        check_fd()
    if total != expected[2]:
        raise ValueError('short source')
    print('PHYSICAL_UPLOAD_COMPLETE',path.name,'bytes',total,
          'elapsed_seconds',round(time.monotonic()-started,1),flush=True)
    check = hashlib.sha256()
    size = 0
    readback_started = time.monotonic()
    last_readback_progress = readback_started
    with subprocess.Popen(stream_command()+['cat',key],stdout=subprocess.PIPE) as proc:
        try:
            with proc.stdout as pipe,compression_pipe(pipe,key,decode=True) as data:
                while chunk := data.read(1024*1024):
                    size += len(chunk)
                    if size > total:
                        raise ValueError('oversized readback')
                    check.update(chunk)
                    now = time.monotonic()
                    if now - last_readback_progress >= 30:
                        print('PHYSICAL_READBACK_PROGRESS',path.name,'bytes',size,
                              'of',total,'elapsed_seconds',round(now-readback_started,1),flush=True)
                        last_readback_progress = now
            if proc.wait():
                raise ConnectionError('physical readback transport failed')
            if (size,check.hexdigest()) != (total,sha.hexdigest()):
                raise ValueError('physical readback mismatch')
        except BaseException:
            proc.kill()
            raise
    print('PHYSICAL_READBACK_COMPLETE',path.name,'bytes',size,
          'elapsed_seconds',round(time.monotonic()-readback_started,1),flush=True)
    return dict(bytes=total,sha256=sha.hexdigest(),remote=key)


def verify_restored_physical_pair(db_path, wal_path, expected_records):
    """Qualify a reconstructed SQLite pair in an isolated temporary directory.

    This function must only receive local downloaded copies, never live shards.
    SQLite is permitted to create sidecars in the temporary restore directory.
    """
    if db_path.parent != wal_path.parent:
        raise ValueError('restore components must share a directory')
    if wal_path.name != db_path.name + '-wal':
        raise ValueError('restore WAL name mismatch')
    with closing(sqlite3.connect(db_path.as_uri() + '?mode=ro', uri=True, timeout=5)) as conn:
        conn.execute('PRAGMA query_only=ON')
        conn.execute('PRAGMA trusted_schema=OFF')
        if conn.execute('PRAGMA quick_check(1)').fetchone() != ('ok',):
            raise ValueError('restored SQLite quick_check failed')
        rows = conn.execute("SELECT count(*) FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick'").fetchone()[0]
        if rows != expected_records:
            raise ValueError('restored SQLite row count mismatch')
    return rows


def qualify_remote_physical_restore(manifest_key, *, scratch_dir=None):
    """Download, verify and open a physical backup without touching live shards.

    Uses temporary disk rather than holding the restored database in RAM.
    Only a successfully restored DB/WAL pair qualifies as recoverable.
    """
    # Reserve enough free scratch disk before downloading any large DB. The
    # readback itself is streamed and never buffered in Python memory.
    cmd = stream_command()
    with subprocess.Popen(cmd + ['cat', manifest_key], stdout=subprocess.PIPE) as proc:
        try:
            raw = proc.stdout.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024 or proc.wait():
                raise ValueError('manifest readback failed or oversized')
        except BaseException:
            proc.kill()
            raise
    manifest = json.loads(raw)
    if manifest.get('format') not in ('sqlite-physical-v1', 'sqlite-physical-v2'):
        raise ValueError('unsupported physical restore format')
    database = manifest.get('database')
    if not isinstance(database, str) or not re.fullmatch(
            r'shared_index_observations_\d{4}_\d{2}_\d{2}\.sqlite3', database):
        raise ValueError('unsafe physical restore database name')
    records = manifest.get('records')
    if type(records) is not int or records < 1:
        raise ValueError('invalid physical restore record count')
    files = manifest.get('files')
    if not isinstance(files, dict) or database not in files or set(files) - {database, database + '-wal'}:
        raise ValueError('invalid physical restore component set')
    # Require enough disk for all uncompressed components plus a fixed margin.
    # No live journal is touched and no partial restore survives failure.
    required = sum(entry.get('bytes', 0) for entry in files.values()
                   if isinstance(entry, dict) and type(entry.get('bytes')) is int)
    if required <= 0 or required > 2**63 - 1:
        raise ValueError('invalid restore size')
    scratch_root = Path(scratch_dir) if scratch_dir is not None else Path(tempfile.gettempdir())
    if shutil.disk_usage(scratch_root).free < required + 512 * 1024**2:
        raise OSError('insufficient isolated restore disk reserve')
    with tempfile.TemporaryDirectory(prefix='algo-restore-', dir=scratch_dir) as temp:
        directory = Path(temp)
        for name, entry in files.items():
            guard_snapshot_anonymous_memory()
            if not isinstance(entry, dict):
                raise ValueError('invalid physical restore entry')
            remote, length, digest_value = (entry.get('remote'), entry.get('bytes'), entry.get('sha256'))
            if not isinstance(remote, str) or not remote.startswith(manifest_key.rsplit('/', 1)[0] + '/'):
                raise ValueError('physical restore component outside manifest directory')
            if not remote.endswith(('.gz', '.zst')) or type(length) is not int or length < 0:
                raise ValueError('invalid physical restore component size')
            if not isinstance(digest_value, str) or not re.fullmatch(r'[0-9a-f]{64}', digest_value):
                raise ValueError('invalid physical restore checksum')
            total, checksum = 0, hashlib.sha256()
            with (directory / name).open('xb') as output:
                with subprocess.Popen(cmd + ['cat', remote], stdout=subprocess.PIPE) as proc:
                    try:
                        with proc.stdout as pipe, compression_pipe(pipe, remote, decode=True) as data:
                            while chunk := data.read(1024 * 1024):
                                total += len(chunk)
                                if total > length:
                                    raise ValueError('oversized physical restore component')
                                checksum.update(chunk)
                                output.write(chunk)
                        if proc.wait():
                            raise ValueError('physical restore download failed')
                    except BaseException:
                        proc.kill()
                        raise
            if total != length or checksum.hexdigest() != digest_value:
                raise ValueError('physical restore checksum mismatch')
        db_path = directory / database
        wal_path = directory / (database + '-wal')
        result = verify_restored_physical_pair(db_path, wal_path, records)
    return {'status': 'RESTORE_VERIFIED', 'database': database, 'records': result,
            'manifest': manifest_key}


def readback_manifest(key, payload):
    cmd = stream_command()
    subprocess.run(cmd+['rcat',key,'--size',str(len(payload))],input=payload,check=True)
    with subprocess.Popen(cmd+['cat',key],stdout=subprocess.PIPE) as proc:
        try:
            with proc.stdout as pipe:
                actual=pipe.read(len(payload)+1)
            if proc.wait() or actual != payload:
                raise ValueError('manifest readback mismatch')
        except BaseException:
            proc.kill()
            raise


def create_physical_table(db):
    db.execute('CREATE TABLE IF NOT EXISTS physical_copies(name,stamp,records,manifest,verified_at,PRIMARY KEY(name,stamp))')


def qualify_physical_sqlite_components(p, expected):
    """Reject structurally incomplete DB/WAL pairs before publishing receipts.

    Read only fixed-size headers; never checkpoint or mutate live recorder files.
    This is a structural gate, not a replacement for restore-time quick_check.
    """
    db_identity = expected.get('')
    if db_identity is None or db_identity[2] < 100:
        raise ValueError('invalid physical SQLite database size')
    with p.open('rb') as source:
        header = source.read(100)
    if header[:16] != b'SQLite format 3\x00':
        raise ValueError('invalid physical SQLite database header')
    page_size = int.from_bytes(header[16:18], 'big') or 65536
    if page_size < 512 or page_size > 65536 or page_size & (page_size - 1):
        raise ValueError('invalid physical SQLite page size')
    if db_identity[2] % page_size:
        raise ValueError('incomplete physical SQLite database page')
    wal_identity = expected.get('-wal')
    if wal_identity is not None and wal_identity[2]:
        if wal_identity[2] < 32:
            raise ValueError('incomplete SQLite WAL header')
        with Path(str(p) + '-wal').open('rb') as source:
            wal_header = source.read(32)
        if wal_header[:4] not in (bytes.fromhex('377f0682'), bytes.fromhex('377f0683')):
            raise ValueError('invalid SQLite WAL magic')
        wal_page_size = int.from_bytes(wal_header[8:12], 'big') or 65536
        if wal_page_size != page_size:
            raise ValueError('SQLite DB/WAL page size mismatch')
        if (wal_identity[2] - 32) % (24 + page_size):
            raise ValueError('incomplete SQLite WAL frame')


def physical_snapshot(p,db):
    """Evening-only physical snapshot. No local full-size copy and no deletion.
    
    SQLite validates the source view, then unchanged physical DB/WAL bytes are
    streamed independently. Any modification before verification invalidates the
    receipt. The WAL (when present) must travel with the DB on restore.
    """
    if db.execute('SELECT 1 FROM copies WHERE name=? AND stamp=?',(p.name,signature(p))).fetchone():
        print('PREVIOUSLY_VERIFIED',p.name,flush=True)
        return
    guard_snapshot_anonymous_memory()
    expected = physical_identity(p)
    qualify_physical_sqlite_components(p, expected)
    ensure_identity(p, expected)
    stamp = json.dumps(expected,sort_keys=True)
    if db.execute('SELECT 1 FROM physical_copies WHERE name=? AND stamp=?',(p.name,stamp)).fetchone():
        print('PHYSICAL_PREVIOUSLY_VERIFIED',p.name,flush=True)
        return
    if shutil.disk_usage(STATE).free < 512*1024**2:
        raise OSError('insufficient evidence reserve')
    # An immutable, WAL-free view avoids creating fresh sidecars during the
    # check. It is accepted only if the source remains physically unchanged.
    uri=p.as_uri()+'?mode=ro'
    if not expected.get('-wal', [0,0,0])[2]:
        uri+='&immutable=1'
    with closing(sqlite3.connect(uri,uri=True,timeout=1)) as src:
        src.execute('PRAGMA query_only=ON')
        src.execute('PRAGMA trusted_schema=OFF')
        src.execute('PRAGMA temp_store=MEMORY')
        src.execute('PRAGMA cache_size=-8192')
        src.execute('BEGIN')
        if src.execute('PRAGMA quick_check(1)').fetchone()!=('ok',):
            raise ValueError('integrity check failed')
        rows=src.execute("SELECT count(*) FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick'").fetchone()[0]
        if not rows:
            raise ValueError('empty index journal')
        src.rollback()
    # SQLite read-only WAL access may update WAL ctime without changing
    # its content. Never accept inode, size, or mtime changes here.
    verified_identity = physical_identity(p)
    if set(verified_identity) != set(expected):
        raise ValueError('physical source changed')
    for suffix in expected:
        before = expected[suffix]
        after = verified_identity[suffix]
        if before[:4] != after[:4]:
            raise ValueError('physical source changed')
        if suffix != '-wal' and before[4] != after[4]:
            raise ValueError('physical source changed')
    expected = verified_identity
    stamp = json.dumps(expected, sort_keys=True)

    # SQLite read-only validation may update WAL ctime.
    # Recheck the final identity before creating another receipt.
    if db.execute(
        'SELECT 1 FROM physical_copies WHERE name=? AND stamp=?',
        (p.name, stamp)
    ).fetchone():
        print('PHYSICAL_PREVIOUSLY_VERIFIED', p.name, flush=True)
        return

    use_zstd = os.access(ZSTD,os.X_OK)
    suffix_ext = 'zst' if use_zstd else 'gz'
    remote = PHYSICAL_REMOTE.removesuffix('-v1')+'-v2' if use_zstd else PHYSICAL_REMOTE
    root=f'{remote}/{p.name}/{os.urandom(16).hex()}'
    files={}
    for suffix, identity in expected.items():
        guard_snapshot_anonymous_memory()
        ensure_identity(p,expected)
        if suffix == '-wal' and identity[2] == 0:
            # A zero-length WAL conveys no recovery state.
            continue
        name=p.name+suffix
        files[name]=stream_component(Path(str(p)+suffix),f'{root}/{name}.{suffix_ext}',identity)
        ensure_identity(p,expected)
    manifest=dict(format='sqlite-physical-v2' if use_zstd else 'sqlite-physical-v1',database=p.name,records=rows,files=files,
                  source_quick_check='ok',captured_at=dt.datetime.now(IST).isoformat())
    if use_zstd:
        manifest.update(compression='zstd',level=3)
    key=f'{root}/manifest.json'
    payload=json.dumps(manifest,sort_keys=True).encode()
    readback_manifest(key,payload)
    ensure_identity(p,expected)
    qualify_physical_sqlite_components(p, expected)
    ensure_identity(p,expected)
    with db:
        db.execute('INSERT INTO physical_copies VALUES(?,?,?,?,?)',
                   (p.name,stamp,rows,key,dt.datetime.now(IST).isoformat()))
    print('PHYSICAL_READBACK_VERIFIED',p.name,rows,key,flush=True)


def report(paths,db):
    ledger=BASE/'shared_index_observations_arrival_sequence.sqlite3'
    version='unknown'
    try:
        with closing(sqlite3.connect(ledger.as_uri()+'?mode=ro',uri=True,timeout=.2)) as conn:
            row=conn.execute('SELECT version,healthy FROM shared_replay_roster_state WHERE singleton=1').fetchone()
            if row:
                version=str(row[0]) if row[1]==1 else 'unhealthy'
    except sqlite3.Error:
        pass
    print('ROSTER_VERSION',version,'DELETION_DISABLED')
    for i,p in enumerate(paths):
        match=db.execute('SELECT records FROM copies WHERE name=? AND stamp=?',(p.name,signature(p))).fetchone()
        try:
            physical=db.execute('SELECT records FROM physical_copies WHERE name=? AND stamp=?',
                                (p.name,json.dumps(physical_identity(p),sort_keys=True))).fetchone()
        except (ValueError,OSError):
            physical=None
        print('KEEP_LATEST' if i==0 else 'KEEP_PENDING_MIGRATION',p.name,
              'stable_verified_rows='+str(match[0]) if match else
              'physical_verified_rows='+str(physical[0]) if physical else 'no_stable_receipt')

def run(bootstrap=False):
    with (STATE/'worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        batch(bootstrap)

def online_sqlite_snapshot(p, db):
    """Create a consistent read-only SQLite backup in staging without interrupting live WAL writers."""
    use_zstd = os.access(ZSTD, os.X_OK)
    suffix_ext = 'zst' if use_zstd else 'gz'
    remote = PHYSICAL_REMOTE.removesuffix('-v1') + '-v2' if use_zstd else PHYSICAL_REMOTE
    root = f'{remote}/{p.name}/{os.urandom(16).hex()}'
    staging_dir = Path(tempfile.mkdtemp(prefix='online-sqlite-snap-', dir=str(STATE if STATE.exists() else tempfile.gettempdir())))
    staged_db = staging_dir / p.name
    try:
        with closing(sqlite3.connect(p.as_uri() + '?mode=ro', uri=True, timeout=5.0)) as src:
            src.execute('PRAGMA query_only=ON')
            with closing(sqlite3.connect(staged_db)) as dst:
                src.backup(dst, pages=256)
        with closing(sqlite3.connect(staged_db.as_uri() + '?mode=ro', uri=True, timeout=5.0)) as chk:
            chk.execute('PRAGMA query_only=ON')
            if chk.execute('PRAGMA quick_check(1)').fetchone() != ('ok',):
                raise ValueError('integrity check failed')
            rows = chk.execute(
                "SELECT count(*) FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick'"
            ).fetchone()[0]
            if not rows:
                raise ValueError('empty index journal')
        identity = physical_identity(staged_db)['']
        files = {p.name: stream_component(staged_db, f'{root}/{p.name}.{suffix_ext}', identity)}
        manifest = dict(
            format='sqlite-online-backup-v2' if use_zstd else 'sqlite-online-backup-v1',
            database=p.name,
            records=rows,
            files=files,
            source_quick_check='ok',
            captured_at=dt.datetime.now(IST).isoformat(),
        )
        if use_zstd:
            manifest.update(compression='zstd', level=3)
        key = f'{root}/manifest.json'
        payload = json.dumps(manifest, sort_keys=True).encode()
        readback_manifest(key, payload)
        with db:
            db.execute(
                'INSERT INTO physical_copies VALUES(?,?,?,?,?)',
                (p.name, json.dumps({'online_backup': identity}, sort_keys=True), rows, key, dt.datetime.now(IST).isoformat()),
            )
        print('ONLINE_BACKUP_READBACK_VERIFIED', p.name, rows, key, flush=True)
    finally:
        shutil.rmtree(staging_dir, ignore_errors=True)


def physical_snapshot_with_retry(p, db, *, attempts=2, delay_seconds=2):
    """Retry only transport failures, always using a fresh physical archive root.

    Failed attempts cannot create evidence receipts. Never resume partial
    compressed streams: a fresh upload plus SHA256 readback is safer.
    """
    if attempts < 1:
        raise ValueError('attempts must be positive')
    for attempt in range(1, attempts + 1):
        try:
            return physical_snapshot(p, db)
        except ValueError as exc:
            if 'physical source changed' in str(exc):
                print('PHYSICAL_SOURCE_BUSY_FALLBACK_ONLINE', p.name, flush=True)
                return online_sqlite_snapshot(p, db)
            raise
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired,
                BrokenPipeError, ConnectionError) as exc:
            if attempt == attempts:
                raise
            print('PHYSICAL_TRANSFER_RETRY', p.name, 'attempt', attempt,
                  'error', type(exc).__name__, flush=True)
            time.sleep(delay_seconds)


def batch(bootstrap):
    now = dt.datetime.now(IST)
    if not bootstrap and not 16 <= now.hour <= 21:
        raise SystemExit('Outside evening window')
    paths = list(sources())
    if not paths:
        raise SystemExit('No journals found')
    failed = False
    with closing(sqlite3.connect(STATE/'evidence.sqlite3')) as db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('CREATE TABLE IF NOT EXISTS copies(name,stamp,sha256,records,remote,verified_at,PRIMARY KEY(name,stamp))')
        create_physical_table(db)
        for p in paths:
            try:
                today='shared_index_observations_'+now.strftime('%Y_%m_%d')+'.sqlite3'
                if bootstrap and p.name!=today and p.stat().st_size>512*1024**2:
                    raise ValueError('large prior shard deferred to evening')
                if bootstrap:
                    snapshot(p,db,limited=True,online=p.name==today)
                else:
                    physical_snapshot_with_retry(p,db)
            except Exception as exc:
                print('UNVERIFIED',p.name,str(exc),flush=True)
                failed = True
        report(paths,db)
    if failed:
        raise SystemExit(1)

def bootstrap_install():
    if PROGRAM.is_symlink() or digest(PROGRAM) not in (
            'c1f9963f583f27957419ec50ced4d9d59577ef3085c682fbaf31f9f1e3ce1f71',digest(Path(__file__))):
        raise SystemExit('Installed worker differs')
    if subprocess.run(['systemctl','is-active','--quiet',UNIT+'.service']).returncode!=3:
        raise SystemExit('Check active worker before upgrade')
    with tempfile.NamedTemporaryFile(dir=PROGRAM.parent,delete=False) as out:
        out.write(Path(__file__).read_bytes())
        out.flush()
        os.fsync(out.fileno())
    os.chmod(out.name,0o644)
    os.replace(out.name,PROGRAM)
    props=['StateDirectory=algo-drive-snapshot','StateDirectoryMode=0700','ProtectSystem=strict',
           'ReadWritePaths=/var/lib/algo-drive-archive','ProtectHome=yes','PrivateTmp=yes',
           'NoNewPrivileges=yes','Nice=19','IOSchedulingClass=idle','CPUQuota=20%',
           'MemoryMax=384M','RuntimeMaxSec=15min','UMask=0077']
    subprocess.run(['systemd-run','--unit=algo-drive-first','--collect','--wait',
                    *['--property='+v for v in props],'/usr/bin/python3','-I',str(PROGRAM),'first'],check=True)

def upgrade_streaming():
    # Preserve the installed units, credentials, evidence, and trading backend.
    if PROGRAM.is_symlink() or digest(PROGRAM) not in (
            '1cd374d864ffc8c85e956a2609c6660270f65fa41f4e1f906846326927be2ea2',
            'c473dd0594e90c74edf35702f45ef0d0d93666d5aef6c93e9ee4dc42555c47bf',
            digest(Path(__file__))):
        raise SystemExit('Installed worker differs')
    with (STATE/'worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        state = subprocess.check_output(['systemctl','show',UNIT+'.service','-p','ActiveState','--value'],text=True).strip()
        if state not in ('inactive','failed'):
            raise SystemExit('Snapshot worker active')
        with tempfile.NamedTemporaryFile(dir=PROGRAM.parent,delete=False) as out:
            out.write(Path(__file__).read_bytes())
            out.flush()
            os.fsync(out.fileno())
        os.chmod(out.name,0o644)
        os.replace(out.name,PROGRAM)
        fd=os.open(PROGRAM.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    print('STREAMING_SNAPSHOT_INSTALLED',flush=True)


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
    elif sys.argv[1:]==['upgrade-first']:
        bootstrap_install()
    elif sys.argv[1:]==['upgrade-streaming']:
        upgrade_streaming()
    elif sys.argv[1:]==['first']:
        run(True)
    elif len(sys.argv) == 3 and sys.argv[1] == 'verify-restore':
        # Explicit opt-in only. No scheduler, live shard, or backup receipt mutation.
        manifest_key = sys.argv[2]
        if not manifest_key.startswith(PHYSICAL_REMOTE.rsplit('-v1', 1)[0]):
            raise SystemExit('Restore manifest must be inside the configured physical archive')
        print(json.dumps(qualify_remote_physical_restore(manifest_key), sort_keys=True), flush=True)
    elif sys.argv[1:]==['run']:
        run()
    else:
        raise SystemExit('Expected install or run')
