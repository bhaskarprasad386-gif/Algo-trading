#!/usr/bin/env bash
# Run from the reviewed deploy tree. No checkout/reset, feed restart or raw deletion.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
[[ $EUID == 0 && $# == 2 ]] || { echo 'Expected root and START END dates'; exit 1; }
start=$1 end=$2
state=/var/lib/algo-journal-parquet
worker=/opt/algo-journal-e21dd81027c7f1ee19300ff524854938acbec388
name=algo-journal-parquet
units=(algo-drive-snapshot.service algo-drive-retry.service)
if [[ $(systemctl show -p LoadState --value algo-drive-retire.service) == loaded ]]; then
    units+=(algo-drive-retire.service)
fi
for unit in "${units[@]}"; do
    [[ $(systemctl show -p ActiveState --value "$unit") == inactive ]] ||
        { echo "Backup not idle or unknown: $unit"; exit 1; }
done
if [[ ! -e /etc/algo-journal-parquet.env ]]; then
    # The interactive root remote may be the only usable Drive configuration.
    # Probe a private copy, never refresh tokens in the source or log contents.
    python3 -I - "$state" <<'PY'
import configparser, os, stat, subprocess, sys, tempfile
from pathlib import Path

state = Path(sys.argv[1])
dest = state / "rclone.conf"
archive = Path("/var/lib/algo-drive-archive/rclone.conf")
env = {k: v for k, v in os.environ.items() if not k.startswith("RCLONE_")}
state.mkdir(mode=0o700, exist_ok=True)
st = state.lstat()
if not stat.S_ISDIR(st.st_mode) or st.st_uid != 0 or stat.S_IMODE(st.st_mode) != 0o700:
    sys.exit("Unsafe worker state directory")
if os.path.lexists(dest):
    st = dest.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_uid != 0 or st.st_nlink != 1 or st.st_mode & 0o022:
        sys.exit("Unsafe existing worker config")
    if stat.S_IMODE(st.st_mode) != 0o600:
        os.chmod(dest, 0o600)
    print("Keeping existing private worker configuration")
    sys.exit(0)

def trusted(path):
    if not path.is_absolute() or ".." in path.parts:
        return False
    for parent in path.parents:
        st = parent.lstat()
        if not stat.S_ISDIR(st.st_mode) or st.st_uid or st.st_mode & 0o022:
            return False
    st = path.lstat()
    return stat.S_ISREG(st.st_mode) and not st.st_uid and not st.st_mode & 0o022

paths = [archive, Path("/root/.config/rclone/rclone.conf")]
result = subprocess.run(["rclone","config","file"], capture_output=True, text=True, timeout=15)
if result.returncode == 0 and result.stdout.strip():
    paths.append(Path(result.stdout.strip().splitlines()[-1]))
for src in dict.fromkeys(paths):
    try:
        if not trusted(src):
            continue
        cfg = configparser.RawConfigParser()
        cfg.read_string(src.read_text())
        if cfg.get("gdrive", "type", fallback="") != "drive":
            continue
        only = configparser.RawConfigParser()
        only["gdrive"] = dict(cfg["gdrive"])
        with tempfile.TemporaryDirectory(dir=state) as tmp:
            probe = Path(tmp) / "rclone.conf"
            with probe.open("x") as out:
                only.write(out)
            check = subprocess.run(["rclone","--config",str(probe),"lsf",
                "gdrive:AlgoTrading-Historical/physical-snapshots-v2/",
                "--dirs-only","--retries","1"], env=env, capture_output=True, timeout=90)
            if check.returncode or b"shared_index_observations_" not in check.stdout:
                print("Drive access check failed for candidate")
                continue
            os.chmod(probe, 0o600)
            os.link(probe, dest)
        print("Private gdrive config ready, archive listing verified")
        break
    except (OSError, UnicodeError, configparser.Error, subprocess.TimeoutExpired) as exc:
        print("Config candidate skipped", type(exc).__name__)
else:
    sys.exit("No trusted root gdrive config passed archive listing. No credentials printed.")
PY
    bash install-journal-parquet.sh --apply "${units[@]}"
fi
[[ $(systemctl show -p WorkingDirectory --value "$name.service") == "$worker/backend" ]] ||
    { echo 'Review existing publication worker'; exit 1; }
for unit in "${units[@]}"; do
    grep -Fq -- "--backup-unit $unit" /etc/algo-journal-parquet.env ||
        { echo "Missing publication guard for $unit"; exit 1; }
done
systemctl is-enabled --quiet "$name.timer"
systemctl is-active --quiet "$name.timer"
# Only update known standalone worker versions, never user-modified scripts.
python3 -I - <<'PY'
import fcntl, hashlib, os, pathlib, tempfile
P = pathlib.Path
targets = [
    ('snapshot','drive_snapshot.py', {
        '14045b3469b4735693c1dff0541f8dc240a02e232a5bdf064eb0282fda3cf505',
        '1cd374d864ffc8c85e956a2609c6660270f65fa41f4e1f906846326927be2ea2',
        'c473dd0594e90c74edf35702f45ef0d0d93666d5aef6c93e9ee4dc42555c47bf'}),
    ('retire','offline_retention/retire.py', {
        '6c76ae7816886b70184328f889aa4c2dc529d507d626916482f314ddab02e382'}),
]
with open('/var/lib/algo-drive-snapshot/worker.lock','a') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    changes = {}
    for name, source, known in targets:
        path = P('/usr/local/sbin/algo-drive-'+name+'.py')
        if name == 'retire' and not os.path.lexists(path):
            continue
        if path.is_symlink() or not path.is_file():
            raise SystemExit(f'Unexpected worker path {path}')
        old, new = path.read_bytes(), P(source).read_bytes()
        compile(new, source, 'exec')
        if old == new:
            continue
        if hashlib.sha256(old).hexdigest() not in known:
            raise SystemExit(f'Review unknown worker {path}')
        changes[path] = new
    for path, data in changes.items():
        with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
            f.write(data)
            f.flush()
            os.fchmod(f.fileno(),0o644)
            os.fsync(f.fileno())
        os.replace(f.name,path)
        print('Updated',path)
PY
cd "$worker/backend"
"$worker/venv/bin/python" -I -c 'import pyarrow.parquet'
"$worker/venv/bin/python" -E -s -m app.backtesting.journal_daily \
    --state-dir "$state" --queue-backfill "$start" "$end"
systemctl list-timers "$name.timer" --no-pager
