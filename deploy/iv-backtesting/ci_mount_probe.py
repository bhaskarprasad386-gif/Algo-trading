"""Read-only disposable CI probe for the exact qualified worker namespace.

No sockets, data access, evaluator initialization, or modified worker
validation. The output distinguishes differences in systemd mount metadata
from actual mode/privilege/access fence failures.
"""
import json
import os
from pathlib import Path
import runpy
import stat
import sys

def main():
    if os.geteuid()==0 or os.environ.get("IV_DISPOSABLE_CI")!="1":
        raise ValueError("non-root disposable CI probe required")
    validator=runpy.run_path("/srv/iv-replay/code/backend/app/backtesting/iv_replay_isolation.py")
    root=os.lstat("/run")
    dev=f"{os.major(root.st_dev)}:{os.minor(root.st_dev)}"
    raw=Path("/proc/self/mountinfo").read_text()
    rows=[]
    for line in raw.splitlines():
        fields=line.split()
        if len(fields)<6: raise ValueError("malformed mountinfo")
        rows.append((fields,line))
    runtime_devices={row[2] for row,_ in rows if row[4] in ("/run","/run/systemd/incoming")}
    for row,line in rows:
        if row[2] in runtime_devices or row[4] in ("/run","/var/run") or row[4].startswith(("/run/","/var/run/")) or any(x.startswith(("shared:","master:","propagate_from:")) for x in row[6:]):
            print("MOUNT_EVIDENCE",line,flush=True)
    fs=os.statvfs("/run")
    print(json.dumps({"contract":"iv-dashboard-ci-runtime-mount-diagnostic-v1","uid":os.geteuid(),
        "run_device":dev,"run_owner":root.st_uid,"run_mode":oct(stat.S_IMODE(root.st_mode)),
        "run_readonly":bool(fs.f_flag & os.ST_RDONLY),"run_bytes":fs.f_blocks*fs.f_frsize,
        "traverse":os.access("/run",os.X_OK,effective_ids=True),
        "run_alias":os.path.realpath("/var/run"),"kernel":os.uname().release,
        "cgroup":Path("/proc/self/cgroup").read_text().strip()},sort_keys=True),flush=True)
    status=dict(line.split(":",1) for line in Path("/proc/self/status").read_text().splitlines() if ":" in line)
    validator["verify_privilege_fences"](status)
    validator["verify_private_run"]()
    print("CI_EXACT_RUNTIME_MOUNT_PROBE_PASS",flush=True)

if __name__=="__main__":main()
