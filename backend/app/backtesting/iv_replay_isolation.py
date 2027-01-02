"""Fail-closed checks for the dedicated Linux replay worker, not a live dependency."""
from pathlib import Path
import os
import re
import stat

UNIT = "algo-iv-offline-replay.service"
MAX_MEMORY = 768 * 1024 * 1024
MAX_READ = 4 * 1024 * 1024
MAX_WRITE = 1024 * 1024
MAX_OUTPUT_BYTES = 2 * 1024**3
MIN_FREE_BYTES = 3 * 1024**3
MAX_OUTPUT_ENTRIES = 1024
MAX_PRIVATE_RUN_BYTES = 16 * 1024**2


def _number(raw, label):
    if not re.fullmatch(r"[0-9]+", raw.strip()):
        raise ValueError("missing finite replay limit: " + label)
    return int(raw)


def device_identity(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]+:[0-9]+", value):
        raise ValueError("verified block-device major:minor required")
    return value


def resolve_io_device(filesystem_device, *, sysfs=Path("/sys")):
    """Resolve a direct disk or its partition via kernel sysfs, never by guessing.

    Stacked/virtual devices (dm, md, loop, etc.) need a separate verified
    multi-layer policy. Reject rather than selecting an arbitrary I/O row.
    """
    filesystem_device = device_identity(filesystem_device)
    devices = (sysfs / "devices").resolve(strict=True)
    links = sysfs / "dev/block"
    def read_identity(node):
        return device_identity((node / "dev").read_text().strip())
    def kind(node):
        rows = [line.split("=", 1)[1] for line in (node/"uevent").read_text().splitlines()
                if line.startswith("DEVTYPE=")]
        if len(rows) != 1:
            raise ValueError("ambiguous kernel block topology")
        return rows[0]
    node = (links / filesystem_device).resolve(strict=True)
    if (not node.is_relative_to(devices) or node.is_relative_to(devices/"virtual")
            or read_identity(node) != filesystem_device):
        raise ValueError("unsupported or mismatched filesystem block topology")
    if kind(node) == "partition":
        if _number((node/"partition").read_text(), "partition") <= 0:
            raise ValueError("invalid kernel partition")
        disk = node.parent
    elif kind(node) == "disk" and not (node/"partition").exists():
        disk = node
    else:
        raise ValueError("unsupported filesystem block topology")
    io_device = read_identity(disk)
    if (kind(disk) != "disk" or (disk/"partition").exists()
            or (links/io_device).resolve(strict=True) != disk
            or any((disk/"slaves").iterdir())):
        raise ValueError("unsupported or ambiguous underlying I/O disk")
    if (disk == node) != (io_device == filesystem_device):
        raise ValueError("inconsistent filesystem and I/O device identities")
    return io_device


def verify_device_topology(paths, filesystem_device, expected_io_device):
    """Independently check the worker's mounted roots and kernel disk lineage."""
    filesystem_device = device_identity(filesystem_device)
    expected_io_device = device_identity(expected_io_device)
    for path in paths:
        info = os.stat(path)
        actual = f"{os.major(info.st_dev)}:{os.minor(info.st_dev)}"
        if actual != filesystem_device:
            raise ValueError("research filesystem device changed: " + str(path))
    observed = resolve_io_device(filesystem_device)
    if observed != expected_io_device:
        raise ValueError("research parent disk identity differs from reviewed launcher")
    return observed


def validate_limits(read, *, device):
    """Validate observed kernel controls; read is relative to the unit cgroup."""
    device_identity(device)
    quota, period = read("cpu.max").split()
    quota, period = _number(quota,"cpu.max"), _number(period,"cpu.max period")
    if not 0 < quota * 4 <= period:
        raise ValueError("replay CPU quota exceeds 25% of one core")
    memory = _number(read("memory.max"),"memory.max")
    swap = _number(read("memory.swap.max"),"memory.swap.max")
    tasks = _number(read("pids.max"),"pids.max")
    if not 0 < memory <= MAX_MEMORY or swap != 0 or not 0 < tasks <= 16:
        raise ValueError("replay memory/swap/task limit not enforced")
    rows = [line.split() for line in read("io.max").splitlines() if line.strip()]
    records = [row[1:] for row in rows if row[0] == device]
    if len(records)!=1:
        raise ValueError(f"missing unique replay device I/O cap for {device}; observed: " +
                         ",".join(row[0] for row in rows))
    pairs = [field.split("=",1) for field in records[0]]
    caps = dict(pairs)
    if len(caps) != len(pairs):
        raise ValueError("duplicate replay device I/O cap fields")
    rbps, wbps = (_number(caps.get(k,""),k) for k in ("rbps","wbps"))
    if not 0 < rbps <= MAX_READ or not 0 < wbps <= MAX_WRITE:
        raise ValueError("replay I/O bandwidth cap not enforced")
    return {"cpu_quota_us":quota,"cpu_period_us":period,"memory_max_bytes":memory,
            "swap_max_bytes":swap,"tasks_max":tasks,"device":device,
            "read_bytes_per_second":rbps,"write_bytes_per_second":wbps}


def validate_private_run_mount(raw, device):
    """Reject host propagation and runtime aliases; recognize only systemd's
    own per-unit incoming bind under the inaccessible private tmpfs.

    This is mount metadata, not an access proof. verify_private_run additionally
    requires root ownership, mode 000, effective access denial and a size cap.
    """
    device_identity(device)
    all_mounts, roots, incoming = [], [], []
    required = {"ro", "nosuid", "nodev", "noexec"}
    for line in raw.splitlines():
        left, sep, right = line.partition(" - ")
        fields, fs = left.split(), right.split()
        if not sep or len(fields) < 6 or len(fs) != 3:
            raise ValueError("invalid replay mountinfo")
        # MountFlags=private must prevent propagation in both directions,
        # including from an ancestor or unrelated mount into the namespace.
        if any(f.startswith(("shared:", "master:", "propagate_from:")) for f in fields[6:]):
            raise ValueError("replay mount propagation is not private: " + fields[4])
        all_mounts.append((fields, fs))
        target = fields[4]
        if target == "/run":
            roots.append((fields, fs))
        elif target == "/run/systemd/incoming":
            incoming.append((fields, fs))
        elif target.startswith("/run/") or target == "/var/run" or target.startswith("/var/run/"):
            raise ValueError("unexpected nested or aliased replay runtime mount: " + target)
    if len(roots) != 1:
        raise ValueError("unique private /run mount required")
    fields, fs = roots[0]
    def hardened(row):
        opts = set(row[5].split(","))
        return required <= opts and "rw" not in opts and not row[6:]
    if (fields[2] != device or fields[3] != "/" or fs[:2] != ["tmpfs", "tmpfs"]
            or not hardened(fields)):
        raise ValueError("private /run must be a hardened standalone read-only tmpfs")
    if len(incoming) > 1:
        raise ValueError("duplicate replay systemd incoming mount")
    incoming_device = None
    if incoming:
        row, nested_fs = incoming[0]
        # systemd 255 creates this unit-specific bind before exec. It is
        # backed by host tmpfs, not the 16 MiB /run. Never accept a different
        # source, a reachable ancestor, shared/slave mount, or any submount.
        if (row[1] != fields[0] or row[2] == device
                or row[3] != "/systemd/propagate/" + UNIT
                or nested_fs[:2] != ["tmpfs", "tmpfs"] or not hardened(row)):
            raise ValueError("unverified replay systemd incoming mount")
        device_identity(row[2])
        incoming_device = row[2]
    masks = []
    for row, fs in all_mounts:
        if row[2] == device and row[4] != "/run":
            raise ValueError("aliased replay runtime device: " + row[4])
        if row[2] == incoming_device and row[4] != "/run/systemd/incoming":
            # Other systemd sandbox controls can bind its mode-000
            # inaccessible nodes from the same host tmpfs (e.g. /opt).
            # Only those exact mask sources are safe candidates; the worker
            # must then independently confirm each target denies all access.
            if (row[3] not in ("/systemd/inaccessible/dir", "/systemd/inaccessible/reg",
                               "/systemd/inaccessible/chr", "/systemd/inaccessible/blk",
                               "/systemd/inaccessible/fifo", "/systemd/inaccessible/sock")
                    or fs[:2] != ["tmpfs", "tmpfs"] or not row[4].startswith("/")):
                raise ValueError("aliased replay runtime device: " + row[4])
            # Mountinfo escapes whitespace and backslashes in paths.
            masks.append(re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m[1], 8)), row[4]))
    return masks


def verify_privilege_fences(status):
    """Require actual kernel privilege state, not just unit properties."""
    if status.get("NoNewPrivs", "").strip() != "1" or status.get("Seccomp", "").strip() != "2":
        raise ValueError("replay privilege and seccomp fences missing")
    for key in ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"):
        if not re.fullmatch(r"0{16}", status.get(key, "").strip()):
            raise ValueError("replay capability fence missing: " + key)


def verify_private_run():
    """Prove the mode-000 boundary from the dedicated worker itself.

    No directory listing or IPC connection: even looking up a child must be
    denied before the kernel can reach systemd's internal incoming bind.
    """
    root = "/run"
    info = os.lstat(root)
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != 0
            or stat.S_IMODE(info.st_mode) != 0):
        raise ValueError("root-owned mode-000 private /run directory required")
    device = f"{os.major(info.st_dev)}:{os.minor(info.st_dev)}"
    masks = validate_private_run_mount(Path("/proc/self/mountinfo").read_text(), device)
    fs = os.statvfs(root)
    if (not fs.f_flag & os.ST_RDONLY
            or not 0 < fs.f_blocks * fs.f_frsize <= MAX_PRIVATE_RUN_BYTES):
        raise ValueError("private /run must be read-only and bounded to 16 MiB")
    alias = os.stat("/var/run")
    if (os.path.realpath("/var/run") != root
            or (alias.st_dev, alias.st_ino) != (info.st_dev, info.st_ino)):
        raise ValueError("/var/run must resolve to the same private /run")
    for path in masks:
        if any(os.access(path, mode, effective_ids=True) for mode in (os.R_OK, os.W_OK, os.X_OK)):
            raise ValueError("replay runtime mask accessible: " + path)
    for path in (root, "/var/run"):
        if any(os.access(path, mode, effective_ids=True) for mode in (os.R_OK, os.W_OK, os.X_OK)):
            raise ValueError("replay runtime access fence not enforced: " + path)
        for name in ("systemd/incoming", "systemd/private", "dbus/system_bus_socket"):
            # A missing child is not sufficient: require actual traversal
            # denial at the private root, even for a nonexistent socket.
            try:
                os.stat(path + "/" + name)
            except PermissionError:
                continue
            except OSError as exc:
                raise ValueError("replay runtime traversal denial not proven: " + path + "/" + name) from exc
            raise ValueError("replay runtime child reachable: " + path + "/" + name)
    return True


def verify_protected_paths():
    for path in ("/opt", "/var/lib/algo-trading", "/home"):
        if os.access(path, os.R_OK) or os.access(path, os.X_OK):
            raise ValueError("replay production path accessible: " + path)


def verify_worker(*, input_root, output_root):
    """No env-only bypass: production CLI requires the real dedicated cgroup."""
    import pwd
    if (os.getuid()==0 or os.getuid()!=pwd.getpwnam("algo-iv-replay").pw_uid
            or os.geteuid()!=os.getuid() or os.getegid()!=os.getgid()):
        raise ValueError("dedicated non-root replay user required")
    if os.environ.get("DATABASE_URL")!="sqlite:///:memory:" or os.environ.get("IV_REPLAY_ISOLATED")!="1":
        raise ValueError("private replay environment required")
    from app.backtesting.iv_replay_bootstrap import validate_offline_environment
    validate_offline_environment(os.environ)
    if not re.fullmatch(r"[0-9a-f]{40}",os.environ.get("IV_REPLAY_CODE_SHA","")):
        raise ValueError("verified code revision required")
    rows=[line[3:] for line in Path("/proc/self/cgroup").read_text().splitlines() if line.startswith("0::")]
    if len(rows)!=1 or Path(rows[0]).name!=UNIT:
        raise ValueError("actual dedicated cgroup-v2 systemd unit required")
    cg=Path("/sys/fs/cgroup"+rows[0])
    filesystem_device=os.environ.get("IV_REPLAY_DEVICE")
    io_device=verify_device_topology(
        (input_root,output_root,"/srv/iv-replay/code","/srv/iv-replay/venv"),
        filesystem_device,os.environ.get("IV_REPLAY_IO_DEVICE"))
    limits=validate_limits(lambda name:(cg/name).read_text(),device=io_device)
    status=dict(line.split(":",1) for line in Path("/proc/self/status").read_text().splitlines() if ":" in line)
    verify_privilege_fences(status)
    interfaces={line.split(":",1)[0].strip() for line in Path("/proc/net/dev").read_text().splitlines()[2:] if ":" in line}
    if interfaces!={"lo"}:
        raise ValueError("replay requires a private loopback-only network namespace")
    private_run = verify_private_run()
    verify_protected_paths()
    if any(os.access(path,os.W_OK) for path in (input_root,"/srv/iv-replay/code","/srv/iv-replay/venv")):
        raise ValueError("research checkout and inputs must be read-only to replay user")
    if input_root!=Path("/srv/iv-replay/input") or output_root!=Path("/var/lib/algo-iv-offline-replay"):
        raise ValueError("fixed dedicated replay input and output roots required")
    if Path.cwd()!=output_root or any(p.exists() for p in (
        output_root/".env",Path("/srv/iv-replay/code/.env"),Path("/srv/iv-replay/code/backend/.env"))):
        raise ValueError("unexpected working directory or application dotenv file")
    guard_output(output_root)
    return {**limits,"filesystem_device":filesystem_device,"io_device_topology_verified":True,"cgroup":rows[0],"dedicated_uid":os.getuid(),"loopback_only":True,
            "no_new_privileges":True,"seccomp_filter":True,"private_run_ipc_isolated":private_run,
            "host_continuity_certified":False}


def guard_output(root):
    """Never delete prior research or create unbounded accumulated reports."""
    import stat
    count=total=0
    # Report directories have a flat layout. Never follow symlinks or scan
    # arbitrary trees. Unexpected content requires manual operator review.
    for entry in root.iterdir():
        count+=1
        if count>MAX_OUTPUT_ENTRIES or not stat.S_ISDIR(entry.lstat().st_mode):
            raise ValueError("unexpected or excessive replay output entries")
        if not (entry.name.startswith("iv-") or entry.name.startswith(".iv-replay-")):
            raise ValueError("unexpected replay output directory")
        for file in entry.iterdir():
            count+=1
            s=file.lstat()
            if count>MAX_OUTPUT_ENTRIES or not stat.S_ISREG(s.st_mode) or s.st_nlink!=1:
                raise ValueError("unsafe or excessive replay output entries")
            total+=s.st_size
            if total>MAX_OUTPUT_BYTES:
                raise ValueError("replay output retention limit reached; review manually")
    # Reserve space for bounded two-file report in addition to live-host reserve.
    fs=os.statvfs(root)
    if fs.f_bavail*fs.f_frsize<MIN_FREE_BYTES+512*1024**2:
        raise ValueError("insufficient free disk reserve for replay")
    if total>MAX_OUTPUT_BYTES-512*1024**2:
        raise ValueError("insufficient replay output retention headroom")
    return {"existing_output_bytes":total,"existing_output_entries":count}




def _kernel_counters(raw):
    return {key:_number(value,key) for key,value in (line.split() for line in raw.splitlines() if line.strip())}


def worker_sample(isolation):
    """Read only the replay's own cgroup; never poll production or broker endpoints."""
    import resource
    import time
    # Re-prove runtime IPC and capability fences before/after every workload.
    verify_privilege_fences(dict(line.split(":",1) for line in Path("/proc/self/status").read_text().splitlines() if ":" in line))
    verify_private_run()
    cg=Path("/sys/fs/cgroup"+isolation["cgroup"])
    io_device=verify_device_topology(
        ("/srv/iv-replay/input","/var/lib/algo-iv-offline-replay","/srv/iv-replay/code","/srv/iv-replay/venv"),
        isolation["filesystem_device"],isolation["device"])
    limits=validate_limits(lambda name:(cg/name).read_text(),device=io_device)
    for key,value in limits.items():
        if isolation[key]!=value:
            raise ValueError("replay worker resource controls changed during run")
    io={}
    for line in (cg/"io.stat").read_text().splitlines():
        fields=line.split()
        if fields and fields[0]==isolation["device"]:
            io={k:_number(v,k) for k,v in (f.split("=",1) for f in fields[1:])}
    cpu=_kernel_counters((cg/"cpu.stat").read_text())
    mem=_kernel_counters((cg/"memory.events").read_text())
    memory_peak=(cg/"memory.peak")
    return {"monotonic_ns":time.monotonic_ns(),"cpu":cpu,"memory_events":mem,
            "memory_current_bytes":_number((cg/"memory.current").read_text(),"memory.current"),
            "memory_peak_bytes":_number(memory_peak.read_text(),"memory.peak") if memory_peak.exists() else None,
            "device_io":io,"process_peak_rss_bytes":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024}


def worker_measurement(before,after):
    """Measured replay worker resource footprint, not a live continuity certificate."""
    if after["monotonic_ns"]<before["monotonic_ns"]:
        raise ValueError("replay worker monotonic clock regressed")
    def delta(key):
        result={}
        for name,end in after[key].items():
            start=before[key].get(name,0)
            if end<start: raise ValueError("replay cgroup counter regressed: "+name)
            result[name]=end-start
        return result
    memory_events=delta("memory_events")
    if any(memory_events.get(k,0)>0 for k in ("oom","oom_kill","oom_group_kill")):
        raise ValueError("replay worker encountered an OOM event")
    return {"contract":"iv-replay-worker-resource-v1","scope":"CURRENT_ISOLATED_ATTEMPT_BEFORE_PUBLICATION",
            "wall_seconds":(after["monotonic_ns"]-before["monotonic_ns"])/1e9,
            "cpu_delta":delta("cpu"),"io_delta":delta("device_io"),"memory_event_delta":memory_events,
            "memory_peak_bytes":after["memory_peak_bytes"],"memory_current_bytes":after["memory_current_bytes"],
            "process_peak_rss_bytes":after["process_peak_rss_bytes"],
            "live_feed_continuity_certified":False,"production_latency_measured":False}

if __name__ == "__main__":
    # Metadata-only host prerequisite helper, invoked unprivileged with -I -B.
    import sys
    if len(sys.argv) != 3 or sys.argv[1] != "--resolve-io-device":
        raise SystemExit("use --resolve-io-device MAJ:MIN")
    print(resolve_io_device(sys.argv[2]))
