"""Read-only queue and disk health reporting; no live broker dependencies."""
from contextlib import closing
import shutil

def health(catalog, scratch):
    with closing(catalog.connect()) as db:
        rows=db.execute("SELECT verified,COUNT(*),COALESCE(SUM(size),0) FROM artifacts GROUP BY verified").fetchall()
    counts={state:(count,size) for state,count,size in rows}
    disk=shutil.disk_usage(scratch)
    return {"pending":counts.get(0,(0,0))[0],"pending_bytes":counts.get(0,(0,0))[1],
            "verified":counts.get(1,(0,0))[0],"free_bytes":disk.free,
            "disk_warning":disk.free<disk.total//5,"deletion_allowed":False}
