"""Read-only remote quota check; unknown quota is not treated as free space."""
import json
import subprocess
from .drive_archive_transfer import _guard, _remote

def quota(remote):
    _guard()
    _remote(remote,"0"*64)
    result=subprocess.run(["rclone","about",remote,"--json","--contimeout","15s","--timeout","30s"],capture_output=True,check=True,timeout=60)
    data=json.loads(result.stdout)
    total,used,free=(data.get(k) for k in ("total","used","free"))
    known=all(type(v) is int and v>=0 for v in (total,used,free)) and total>0
    return {"known":known,"total":total,"used":used,"free":free,"warning":not known or used*5>=total*4}
