"""Select only existing, verified direct-disk storage on disposable CI.

No formatting, new block devices, production access or topology overrides.
The exact pinned worker resolver remains the authority on device lineage.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys

MIN_FREE = 8 * 1024**3
DEVICE = re.compile(r"/dev/[A-Za-z0-9_-]+\Z")
IDENTITY = re.compile(r"[0-9]+:[0-9]+\Z")


def command(*args):
    return subprocess.check_output(args, text=True, stderr=subprocess.PIPE).strip()


def inspect(root, resolver):
    root = Path(root)
    if not root.is_absolute() or root.resolve(strict=True) != root or not root.is_dir():
        raise ValueError("not canonical existing directory")
    st = root.stat()
    identity = f"{os.major(st.st_dev)}:{os.minor(st.st_dev)}"
    mount = command("findmnt", "-n", "-o", "MAJ:MIN,FSTYPE,OPTIONS", "-T", str(root)).split()
    if len(mount) != 3 or mount[0] != identity or mount[1] not in ("ext4", "xfs"):
        raise ValueError("unsupported or ambiguous mounted filesystem")
    options = set(mount[2].split(","))
    if "rw" not in options or "noexec" in options:
        raise ValueError("scratch filesystem not writable/executable")
    device = str(Path("/dev/block", identity).resolve(strict=True))
    if not DEVICE.fullmatch(device) or not Path(device).is_block_device():
        raise ValueError("not a canonical block device")
    if command("lsblk", "-dnr", "-o", "MAJ:MIN", device) != identity:
        raise ValueError("block identity mismatch")
    try:
        io = command(sys.executable, "-I", "-B", str(resolver), "--resolve-io-device", identity)
    except subprocess.CalledProcessError as exc:
        raise ValueError("pinned worker rejects block topology") from exc
    if not IDENTITY.fullmatch(io):
        raise ValueError("invalid pinned worker I/O identity")
    space = os.statvfs(root)
    if space.f_bavail * space.f_frsize < MIN_FREE:
        raise ValueError("less than 8 GiB free for synthetic CI")
    return {"root": str(root), "device": device, "filesystem": identity, "io_device": io}


def choose(inspect_root, candidates, output_root="/var/lib"):
    """Prefer native /srv only if both roots are already on the same disk."""
    failures = []
    for root in dict.fromkeys(candidates):
        try:
            result = inspect_root(root)
            if root == "/srv":
                output = inspect_root(output_root)
                if (result["filesystem"], result["io_device"]) != (output["filesystem"], output["io_device"]):
                    raise ValueError("native research roots on different devices")
                return {**result, "bind_required": False}, failures
            return {**result, "bind_required": True}, failures
        except (OSError, ValueError, subprocess.CalledProcessError) as exc:
            failures.append({"root": root, "reason": str(exc)})
    return None, failures


def main():
    if (os.environ.get("GITHUB_ACTIONS") != "true"
            or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
            or Path("/proc/1/comm").read_text().strip() != "systemd"
            or os.getuid() == 0 or len(sys.argv) != 2):
        raise SystemExit("disposable GitHub-hosted CI only")
    resolver = Path(sys.argv[1]).resolve(strict=True)
    # Only existing runner scratch locations, not arbitrary mounts or raw disks.
    candidates = ["/srv", "/mnt", "/mnt/resource", "/mnt/data"]
    temp = os.environ.get("RUNNER_TEMP")
    if temp:
        candidates.append(temp)
    result, failures = choose(lambda root: inspect(root, resolver), candidates)
    print(json.dumps({"rejected": failures, "selected": result}), file=sys.stderr, flush=True)
    if result is None:
        raise SystemExit("NO_SUPPORTED_DIRECT_CI_STORAGE: no replay or worker qualification started")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
