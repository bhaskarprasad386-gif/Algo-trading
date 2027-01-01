"""Manual developer/research-host tool: package detached exact IV receipt bytes.

Never uses a live capture directory, broker, scheduler, archive timer or
production database. Run only on an independent research/development host
after the operator has provided detached daily receipt copies.
"""
import argparse
from contextlib import closing
from hashlib import sha256
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile

from app.backtesting.iv_full_day import detached_root
from app.backtesting.iv_replay_receipts import (
    BUNDLE_SCHEMA,MAX_RECEIPT_BYTES,MAX_RECEIPTS,MAX_BUNDLE_BYTES,decode_receipt,ReceiptError,
)

MAX_RAW_BYTES=384*1024**2


def pack(source,output):
    source=detached_root(str(source))
    output=Path(output)
    parent=detached_root(str(output.parent))
    if (not output.is_absolute() or output.parent!=parent or output.suffix!=".sqlite"
            or output.exists() or output.is_symlink() or output.is_relative_to(source)
            or source.is_relative_to(parent)):
        raise ValueError("new SQLite destination in a separate research directory required")
    if source.is_relative_to(Path("/var/lib")) or parent.is_relative_to(Path("/var/lib")):
        raise ValueError("do not use production service storage")
    count=total=0
    sequences={}
    fd,tmp=tempfile.mkstemp(prefix=".iv-native-bundle-",dir=parent)
    os.close(fd)
    try:
        with closing(sqlite3.connect(tmp)) as db,db:
            db.execute(BUNDLE_SCHEMA)
            for file in source.iterdir():
                if not re.fullmatch(r"[0-9a-f]{64}\.json",file.name):
                    raise ReceiptError("unexpected file in detached receipt directory")
                count+=1
                if count>MAX_RECEIPTS: raise ReceiptError("receipt bundle entry limit exceeded")
                digest=file.stem
                fd=os.open(file,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
                with os.fdopen(fd,"rb") as stream:
                    before=os.fstat(stream.fileno())
                    if not stat.S_ISREG(before.st_mode) or before.st_nlink!=1 or not 0<before.st_size<=MAX_RECEIPT_BYTES:
                        raise ReceiptError("receipt must be a detached regular file")
                    raw=stream.read(MAX_RECEIPT_BYTES+1)
                    after=os.fstat(stream.fileno())
                    if (before.st_size,before.st_mtime_ns,before.st_ctime_ns)!=(after.st_size,after.st_mtime_ns,after.st_ctime_ns):
                        raise ReceiptError("detached receipt changed while packaging")
                total+=len(raw)
                if total>MAX_RAW_BYTES: raise ReceiptError("receipt bundle byte limit exceeded")
                decoded=decode_receipt(raw,digest)
                prior=sequences.get(decoded["identity"])
                if prior is not None and prior!=digest: raise ReceiptError("conflicting capture receipt sequence")
                sequences[decoded["identity"]]=digest
                db.execute("INSERT INTO native_iv_receipts VALUES (?,?)",(digest,raw))
        if count==0: raise ReceiptError("no provided receipt files")
        if Path(tmp).stat().st_size>MAX_BUNDLE_BYTES: raise ReceiptError("receipt SQLite bundle size exceeded")
        h=sha256()
        with open(tmp,"rb") as f:
            for chunk in iter(lambda:f.read(1024**2),b""): h.update(chunk)
            os.fsync(f.fileno())
        # Atomic no-overwrite publication; only the tool's own temp is removed.
        os.link(tmp,output)
        os.unlink(tmp)
        rootfd=os.open(parent,os.O_DIRECTORY)
        try: os.fsync(rootfd)
        finally: os.close(rootfd)
        return {"file":str(output),"receipts":count,"raw_bytes":total,"sha256":h.hexdigest()}
    finally:
        for suffix in ("","-journal"):
            p=Path(tmp+suffix)
            if p.exists(): p.unlink()


def main():
    import json
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--detached-research-host-only",action="store_true",required=True)
    parser.add_argument("--source",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    print(json.dumps(pack(args.source,args.output),sort_keys=True))


if __name__=="__main__":
    main()
