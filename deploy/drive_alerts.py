"""Read systemd events, queue notifications and deliver separately from the trading process."""
import datetime as dt
import http.client
import json
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from zoneinfo import ZoneInfo

IST=ZoneInfo("Asia/Kolkata")
STATE=Path("/var/lib/algo-drive-alerts/events.sqlite3")
UNITS=("algo-drive-snapshot","algo-drive-retry","algo-drive-retire","algo-trading","algo-history-retention")
SHARD=r"shared_index_observations_(\d{4}_\d\d_\d\d)\.sqlite3"


def credentials():
    from dotenv import dotenv_values
    values=dotenv_values("/opt/Algo-Trading/backend/.env",interpolate=False)
    token=(values.get("TELEGRAM_BOT_TOKEN") or "").strip()
    chat=(values.get("TELEGRAM_CHAT_ID") or "").strip()
    if not chat:
        admins=[x.strip() for x in (values.get("TELEGRAM_ADMIN_CHAT_IDS") or "").split(",") if x.strip()]
        if len(admins)==1:
            chat=admins[0]
    if ((values.get("TELEGRAM_ENABLED") or "true").strip().lower() not in ("1","yes","true","on")
        or not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+",token)
        or not re.fullmatch(r"-?[0-9]+|@[a-zA-Z0-9_]+",chat)):
        raise RuntimeError("TELEGRAM_CONFIG_REQUIRED")
    return token,chat


def send(text):
    token,chat=credentials()
    conn=http.client.HTTPSConnection("api.telegram.org",timeout=8)
    try:
        conn.request("POST","/bot"+token+"/sendMessage",
                     json.dumps({"chat_id":chat,"text":text}).encode(),{"Content-Type":"application/json"})
        res=conn.getresponse()
        if res.status!=200 or json.loads(res.read(65536)).get("ok") is not True:
            raise RuntimeError("TELEGRAM_REJECTED")
    finally:
        conn.close()


def event(row):
    msg=row.get("MESSAGE","")
    if not isinstance(msg,str):
        return
    manager=row.get("_PID")=="1"
    service=row.get("UNIT" if manager else "_SYSTEMD_UNIT","")
    if service not in [u+".service" for u in UNITS]:
        return
    unit=service.removesuffix(".service")
    when=dt.datetime.fromtimestamp(int(row["__REALTIME_TIMESTAMP"])/1e6,IST)
    stamp=when.strftime("%d %b %Y • %H:%M:%S IST")
    if manager:
        if unit!="algo-trading" and msg.startswith(service+": Failed with result"):
            return "⚠️ "+("BACKUP" if unit in UNITS[:2] else "CLEANUP")+" JOB FAILED\n"+unit+"\n"+stamp
        return
    if unit in UNITS[:2]:
        # The retry logs the same physical receipt twice. Only consume the underlying event.
        m=re.fullmatch(r"(?:PHYSICAL|SNAPSHOT)_READBACK_VERIFIED "+SHARD+r" ([0-9]+) \S+",msg)
        title="✅ GOOGLE DRIVE BACKUP VERIFIED"
    elif unit=="algo-drive-retire":
        m=re.fullmatch("RETIRED "+SHARD+r" ([0-9]+) [a-f0-9]{64}",msg)
        title="🧹 VPS AUTO CLEANUP COMPLETE"
    elif unit=="algo-trading":
        if "RETENTION_HELD" in msg:
            return "⚠️ VPS CLEANUP HELD\nCheck retention logs\n"+stamp
        m=re.search(r"(?:^|\s)RETENTION_RETIRED "+SHARD+r" rows=([0-9]+)\s*$",msg)
        title="🧹 VPS AUTO CLEANUP COMPLETE"
    else:
        # Legacy job has no cloud safeguard. Warn if it ever runs again.
        m=re.fullmatch(r"FREED_GIB=\s*([0-9]+(?:\.[0-9]+)?)",msg)
        if m:
            return "⚠️ LEGACY CLEANUP RAN\nDrive verification not enforced\nFreed "+m[1]+" GiB\n"+stamp
        return
    if m:
        return f"{title}\nIndex journal • {m[1].replace('_','-')}\n{int(m[2]):,} records\n{stamp}"


def collect(db,rows,end):
    with db:
        for row in rows:
            text=event(row)
            if text:
                db.execute("insert or ignore into alerts(id,msg) values(?,?)",(row["__CURSOR"],text))
        db.execute("insert or replace into scan values(1,?)",(end,))


def deliver(db,now,sender=send):
    failed=False
    for key,msg,tries in db.execute("select id,msg,tries from alerts where sent=0 and due<=? order by rowid limit 4",(now,)).fetchall():
        with db:
            try:
                sender(msg)
            except Exception:
                failed=True
                db.execute("update alerts set tries=tries+1,due=? where id=?",(now+min(1800,60*2**min(tries,5)),key))
            else:
                db.execute("update alerts set sent=1 where id=?",(key,))
                print("TELEGRAM_DELIVERED",msg.splitlines()[0],flush=True)
    if failed:
        raise RuntimeError("TELEGRAM_RETRY_PENDING")


def schema(db):
    db.executescript("""create table if not exists scan(k integer primary key,t integer);
    create table if not exists alerts(id text primary key,msg text,sent integer default 0,
        tries integer default 0,due integer default 0);""")


def main():
    now=int(time.time())
    db=sqlite3.connect(STATE)
    schema(db)
    if sys.argv[1:]==["--init"]:
        credentials()
        with db:
            db.execute("insert or ignore into scan values(1,?)",(now,))
        print("ALERT_CONFIG_READY")
        return
    start=db.execute("select t from scan where k=1").fetchone()[0]
    end=min(now-4,start+3600)
    if end<=start:
        deliver(db,now)
        return
    cmd=["journalctl","--quiet","--no-pager","-o","json","--since=@"+str(start),
         "--until=@"+str(end),"--grep=READBACK_VERIFIED|RETIRED|RETENTION_HELD|FREED_GIB|Failed with result"]
    for u in UNITS:
        cmd.extend(["-u",u+".service"])
    proc=subprocess.run(cmd,capture_output=True,timeout=15)
    if proc.returncode not in (0,1) or proc.stderr or (proc.returncode==1 and proc.stdout):
        raise RuntimeError("JOURNAL_SCAN_FAILED")
    collect(db,(json.loads(line) for line in proc.stdout.splitlines()),end)
    deliver(db,now)


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        print("DRIVE_ALERT_ERROR",str(exc) if type(exc) is RuntimeError else type(exc).__name__)
        sys.exit(1)
