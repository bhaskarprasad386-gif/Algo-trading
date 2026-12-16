import retire as r, sqlite3,tempfile,os,subprocess,hashlib
from pathlib import Path
from unittest.mock import patch
from contextlib import closing
real=subprocess.Popen
def cmd(args,**kw):
    return real(['rclone','--config','/dev/null']+args[-2:],**kw)
def fixture(name,sql):
    with closing(sqlite3.connect(r.BASE/name)) as db:
        db.executescript(sql)
for case in ['ok','open','wal','roster','behind','mismatch','changed','active','interrupted','lock']:
 with tempfile.TemporaryDirectory() as d,patch.object(subprocess,'Popen',cmd):
    r.BASE=r.STATE=Path(d)
    r.OWNER=r.BASE/'lock'
    r.OWNER.touch()
    r.REMOTE=d+'/remote'
    r.window=lambda:None
    r.inactive=lambda:r.require(case!='active','active')
    for day in (15,16):
        fixture(f'{r.PREFIX}_2026_12_{day}.sqlite3',f"create table data_catalog(source,timeframe,sequence);insert into data_catalog values('shared-index-runner','tick',{day});")
    new,old=r.inventory()
    fixture(r.PREFIX+'_arrival_sequence.sqlite3',"create table arrival_sequence(source,timeframe,last_sequence);insert into arrival_sequence values('shared-index-runner','tick',16);create table arrival_stream_identity(singleton,stream_id);insert into arrival_stream_identity values(1,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa');"+('create table shared_replay_shard_roster(name);' if case=='roster' else ''))
    fixture(r.PREFIX+'.sqlite3.consumer-checkpoints.sqlite3',f"create table shared_index_consumer_checkpoints(consumer_name,sequence);insert into shared_index_consumer_checkpoints values('a',16),('b',{1 if case=='behind' else 16});")
    if case=='wal':Path(str(old)+'-wal').touch()
    if case=='open':f=old.open()
    if case=='lock':
        f=r.OWNER.open()
        r.fcntl.flock(f,r.fcntl.LOCK_EX)
    saved=r.verify_remote
    if case=='changed':r.verify_remote=lambda *args:old.touch()
    if case=='mismatch':r.verify_remote=lambda p,k,s,h:saved(p,k,s,'x')
    if case=='interrupted':fixture('retirement.sqlite3',"create table retirement(status);insert into retirement values('VERIFIED');")
    try:r.run()
    except (RuntimeError,BlockingIOError) as e:
        print(case,str(e))
        assert case!='ok'
    else:assert case=='ok'
    finally:
        if case in ('lock','open'):f.close()
        r.verify_remote=saved
    assert new.exists() and old.exists()==(case!='ok')
