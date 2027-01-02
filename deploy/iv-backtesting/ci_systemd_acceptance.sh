#!/usr/bin/env bash
# This is exclusively for a NEW ephemeral GitHub-hosted Ubuntu VM, never VPS.
set -euo pipefail
umask 022
test "${GITHUB_ACTIONS:-}" = true
test "${RUNNER_ENVIRONMENT:-}" = github-hosted
test "$(cat /proc/1/comm)" = systemd
test "$(id -u)" != 0
test "$#" = 2
dashboard=$(realpath -e "$1")
worker=$(realpath -e "$2")
SHA=19a696e4d2e7562d2f31eef4f5a67402a81fc7f8
test "$(git -C "$worker" rev-parse HEAD)" = "$SHA"
# No reruns on a machine with an existing installation, and no removal of
# any directories or users even in cleanup.
for p in /srv/iv-replay /srv/iv-backtesting-control /etc/algo-iv-backtesting /var/lib/algo-iv-offline-replay   /var/lib/algo-iv-dashboard-dispatch /run/algo-iv-dashboard; do
  test ! -e "$p" && test ! -L "$p"
done
for u in algo-iv-replay algo-iv-dashboard; do
  ! getent passwd "$u" >/dev/null
  ! getent group "$u" >/dev/null
done
for unit in algo-trading algo-vptx algo-positioning algo-frontend algo-iv-offline-replay algo-iv-backtesting-dispatch algo-iv-backtesting-gateway; do
  test "$(systemctl show "$unit.service" -p LoadState --value)" = not-found
done
day=$(TZ=Asia/Kolkata date +%u)
clock=$(TZ=Asia/Kolkata date +%H%M)
if (( day <= 5 && 10#$clock >= 900 && 10#$clock <= 1545 )); then
  echo "BLOCKED_MARKET_HOURS: real worker gate must run off market; no guard override."
  exit 2
fi
# The runner root can be a COW/device-mapper filesystem. Select only an
# existing direct disk accepted by the exact pinned worker before provisioning.
storage=$(/usr/bin/python3 -I -B "$dashboard/deploy/iv-backtesting/ci_storage.py" \
  "$worker/backend/app/backtesting/iv_replay_isolation.py")
storage_field() {
  /usr/bin/python3 -I -B -c 'import json,sys; print(json.loads(sys.argv[1])[sys.argv[2]])' "$storage" "$1"
}
device=$(storage_field device)
fs_id=$(storage_field filesystem)
io_id_expected=$(storage_field io_device)
bind_required=$(storage_field bind_required)
scratch_root=$(storage_field root)
echo "Disposable synthetic gate on filesystem device $device ($fs_id -> $io_id_expected)"
# Only unmount mounts created by this attempt; never remove files or users.
mounted_research=false
mounted_output=false
cleanup() {
  sudo systemctl stop algo-iv-backtesting-gateway.service algo-iv-backtesting-dispatch.service algo-iv-offline-replay.service >/dev/null 2>&1 || true
  if $mounted_output; then sudo umount /var/lib/algo-iv-offline-replay || true; fi
  if $mounted_research; then sudo umount /srv/iv-replay || true; fi
}
trap cleanup EXIT
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin algo-iv-replay
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin algo-iv-dashboard
sudo install -d -m 0755 /srv/iv-replay /srv/iv-backtesting-control
sudo install -d -m 0700 /etc/algo-iv-backtesting /var/lib/algo-iv-offline-replay
if [[ "$bind_required" == True ]]; then
  scratch=$(sudo mktemp -d "$scratch_root/iv-dashboard-ci.XXXXXXXX")
  sudo install -d -m 0755 "$scratch/research"
  sudo install -d -m 0700 "$scratch/output"
  sudo mount --bind "$scratch/research" /srv/iv-replay
  mounted_research=true
  sudo mount --bind "$scratch/output" /var/lib/algo-iv-offline-replay
  mounted_output=true
fi
for path in /srv/iv-replay /var/lib/algo-iv-offline-replay; do
  test "$(stat -c '%Hd:%Ld' "$path")" = "$fs_id"
  test "$(findmnt -nr -o MAJ:MIN -T "$path")" = "$fs_id"
done
sudo install -d -m 0755 /srv/iv-replay/input
sudo chown algo-iv-replay:algo-iv-replay /var/lib/algo-iv-offline-replay
sudo chmod 0700 /var/lib/algo-iv-offline-replay
sudo cp -a "$worker" /srv/iv-replay/code
sudo chown -R root:root /srv/iv-replay/code
sudo chmod -R go-w /srv/iv-replay/code
sudo /usr/bin/python3 -m venv /srv/iv-replay/venv
sudo /srv/iv-replay/venv/bin/python -m pip install --no-cache-dir -r /srv/iv-replay/code/backend/requirements.txt
sudo /srv/iv-replay/venv/bin/python -m pip check
launcher=/srv/iv-replay/code/backend/scripts/run_iv_full_day_isolated.sh
sudo env -i PATH=/usr/bin:/bin IV_REPLAY_EXPECTED_SHA="$SHA" IV_REPLAY_BLOCK_DEVICE="$device" bash "$launcher" --check-host-only
# Diagnose the actual mount topology under the upstream worker's identical
# systemd options. This is a no-data probe; never substitutes for qualification.
sudo install -m 0644 "$dashboard/deploy/iv-backtesting/ci_mount_probe.py" /srv/iv-backtesting-control/
systemd --version
sudo systemd-run --unit=algo-iv-offline-replay --wait --collect --pipe --service-type=exec \
  -p User=algo-iv-replay -p Group=algo-iv-replay \
  -p StateDirectory=algo-iv-offline-replay -p StateDirectoryMode=0700 \
  -p WorkingDirectory=/var/lib/algo-iv-offline-replay -p UMask=0077 \
  -p CPUQuota=25% -p MemoryMax=768M -p MemorySwapMax=0 -p TasksMax=16 \
  -p IOWeight=10 -p IOSchedulingClass=idle -p Nice=15 \
  -p "IOReadBandwidthMax=$device 4M" -p "IOWriteBandwidthMax=$device 1M" \
  -p RuntimeMaxSec=30 -p LimitFSIZE=268435456 -p LimitNOFILE=128 \
  -p NoNewPrivileges=yes -p PrivateNetwork=yes -p PrivateDevices=yes \
  -p PrivateTmp=yes -p ProtectSystem=strict -p ProtectHome=yes \
  -p ProtectKernelTunables=yes -p ProtectKernelModules=yes -p ProtectControlGroups=yes \
  -p RestrictAddressFamilies=AF_UNIX -p RestrictSUIDSGID=yes \
  -p 'InaccessiblePaths=-/opt -/var/lib/algo-trading' \
  -p RestrictNamespaces=yes -p CapabilityBoundingSet= -p MountFlags=private \
  -p 'NoExecPaths=/run/systemd/incoming' \
  -p 'TemporaryFileSystem=/run:ro,nosuid,nodev,noexec,mode=000,size=16M /tmp:size=128M' \
  -p 'ReadOnlyPaths=/srv/iv-replay/code /srv/iv-replay/input /srv/iv-replay/venv' \
  /usr/bin/env -i PATH=/usr/bin:/bin IV_DISPOSABLE_CI=1 \
  /usr/bin/python3 -I -B /srv/iv-backtesting-control/ci_mount_probe.py
qualification=$(sudo env -i PATH=/usr/bin:/bin IV_REPLAY_EXPECTED_SHA="$SHA" IV_REPLAY_BLOCK_DEVICE="$device" bash "$launcher" --qualify-isolation --synthetic-load)
# This is the actual same-boot worker record (no pre-recorded VPS digest).
sudo /usr/bin/python3 -I -B - "$qualification" <<'PY'
import hashlib,json,pathlib,os,shutil,sys
r=json.loads(sys.argv[1]); path=pathlib.Path(r["qualification_record"])
root=pathlib.Path("/var/lib/algo-iv-offline-replay")
assert path.resolve(strict=True)==path and path.parent.parent==root and path.name=="qualification.json"
raw=path.read_bytes(); assert hashlib.sha256(raw).hexdigest()==r["sha256"]
q=json.loads(raw); assert q["status"]=="QUALIFIED_OFFLINE_WORKER" and q["real_market_data_used"] is False
p=pathlib.Path("/srv/iv-replay/input/qualification.json")
with p.open("xb") as f:f.write(raw);f.flush();os.fsync(f.fileno())
p.chmod(0o444)
PY
# Fixture generation and compaction use separate closed synthetic copies.
# A disposable runner only; the production CLI explicitly rejects /srv/iv-replay.
# Keep the fixture outside the fixed worker input root and production paths.
fixture_root="$scratch_root"
case "$fixture_root" in /home|/home/*) fixture_root=/var/tmp ;; esac
fixture=$(sudo mktemp -d "$fixture_root/iv-dashboard-source.XXXXXXXX")
compact=$(sudo mktemp -d "$fixture_root/iv-dashboard-compact.XXXXXXXX")
sudo env -i PATH=/usr/bin:/bin PYTHONPATH=/srv/iv-replay/code/backend PYTHONDONTWRITEBYTECODE=1 \
  /srv/iv-replay/venv/bin/python -B "$dashboard/deploy/iv-backtesting/ci_fixture.py" \
  --synthetic-only --output "$fixture" > "$RUNNER_TEMP/iv-dashboard-fixture.json"
# Exercise the actual compact projection, pin/coverage handoff, and catalog
# preparation against the same-boot qualification. No fake production units.
sudo /srv/iv-replay/venv/bin/python -I -B - "$SHA" "$device" "$RUNNER_TEMP/iv-dashboard-fixture.json" "$dashboard/deploy/iv-backtesting" "$fixture" "$compact" <<'PY'
from datetime import date
from hashlib import sha256
import json,os,pwd,secrets,shutil,sys
from pathlib import Path
sha,dev,fixture_meta,control,fixture,compact=sys.argv[1:]
sys.path[:0]=[control,"/srv/iv-replay/code/backend"]
from prepare_compact_input import prepare
from prepare_compact_input_plan import compile_plan,stage_names
from prepare_vps_catalog import WORKER_SHA,host_check,read_pinned,validate_qualification,compile_catalog
assert sha==WORKER_SHA
r=json.loads(Path(fixture_meta).read_text())
assert r["synthetic_only"] is True and r["date"]=="2000-01-03"
root=Path("/srv/iv-replay/input"); config=Path("/etc/algo-iv-backtesting")
i,f=r["session"]["iv"],r["session"]["futures"]
export=prepare(fixture,compact,session=r["date"],index="BOTH",
               iv_db=i["name"],iv_sha256=i["sha256"],futures_db=f["name"],futures_sha256=f["sha256"])
assert export["coverage"]["coverage_errors"]==[] and export["replay_executed"] is False
assert export["projections"]["iv_option_observations"]["rows"]==r["options"]
assert export["projections"]["iv_spot_observations"]["rows"]==r["spots"]
assert export["projections"]["data_catalog"]["rows"]==r["futures"]
names=stage_names(r["date"])
for role,original in (("iv","iv.sqlite3"),("futures","futures.sqlite3"),
                      ("preparation","preparation.json"),("manifest","manifest.json")):
    source=Path(export["directory"])/original
    target=root/names[role]
    with source.open("rb") as src,target.open("xb") as dst:
        shutil.copyfileobj(src,dst)
        dst.flush();os.fsync(dst.fileno())
    target.chmod(0o444)
plan,handoff=compile_plan([(r["date"],export["preparation_sha256"])],today=date.today(),root=root,move_bps=10)
assert len(handoff)==1 and handoff[0]["archive_hashes_verified_on_vps"] is False
assert handoff[0]["coverage_recalculated_on_vps"] is False
print("SYNTHETIC_COMPACT_EXPORT_HANDOFF_PASS")
q={"name":"qualification.json","sha256":sha256((root/"qualification.json").read_bytes()).hexdigest()}
host=host_check(dev)
validate_qualification(read_pinned(root,q),host)
catalog,rows=compile_catalog(plan,q,dev,today=date.today(),root=root)
assert rows[0]["status"]=="PENDING_ISOLATED_PREFLIGHT" and rows[0]["coverage_verified"] is False
assert rows[0]["archive_hashes_verified"] is False
print("SYNTHETIC_CATALOG_PRIMITIVES_PASS")
os.umask(0o077)
(config/"catalog.json").write_text(json.dumps(catalog))
(config/"dispatcher.env").write_text("IV_GATEWAY_UID="+str(pwd.getpwnam("algo-iv-dashboard").pw_uid)+"\n")
(config/"owner-token").write_text(secrets.token_hex(32)+"\n")
PY
sudo install -m 0644 "$dashboard/deploy/iv-backtesting/dispatcher.py" "$dashboard/deploy/iv-backtesting/gateway.py" /srv/iv-backtesting-control/
# Only substitute the actual discovered CI block device; unchanged unit
# policies, worker/authorization contracts and resource limits.
sed "s@/dev/vda1 @$device @g" "$dashboard/deploy/iv-backtesting/algo-iv-backtesting-dispatch.service" > "$RUNNER_TEMP/algo-iv-backtesting-dispatch.service"
sudo install -m 0644 "$RUNNER_TEMP/algo-iv-backtesting-dispatch.service" "$dashboard/deploy/iv-backtesting/algo-iv-backtesting-gateway.service" /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start algo-iv-backtesting-gateway.service
# Prove the effective cgroups, not solely requested systemd properties.
dev_id=$(stat -c '%Hd:%Ld' /srv/iv-replay/input)
io_id=$(sudo /srv/iv-replay/venv/bin/python -I -B /srv/iv-replay/code/backend/app/backtesting/iv_replay_isolation.py --resolve-io-device "$dev_id")
test "$io_id" = "$io_id_expected"
sudo /usr/bin/python3 -I -B - "$io_id" <<'PY'
import sys,subprocess
from pathlib import Path
for name,cpu,memory,tasks in (("dispatch",10,512,16),("gateway",5,128,8)):
    cg=subprocess.check_output(["systemctl","show","algo-iv-backtesting-"+name+".service","-p","ControlGroup","--value"],text=True).strip()
    assert cg.startswith("/system.slice/") and cg.endswith(".service")
    root=Path("/sys/fs/cgroup"+cg)
    q,p=map(int,(root/"cpu.max").read_text().split()); assert 0<100*q<=cpu*p
    assert 0<int((root/"memory.max").read_text())<=memory*1024**2
    assert int((root/"memory.swap.max").read_text())==0
    assert 0<int((root/"pids.max").read_text())<=tasks
    if name=="dispatch":
        rows=[line.split() for line in (root/"io.max").read_text().splitlines()]
        caps=[dict(x.split("=") for x in row[1:]) for row in rows if row[0]==sys.argv[1]]
        assert len(caps)==1 and 0<int(caps[0]["rbps"])<=1000000 and 0<int(caps[0]["wbps"])<=1000000
PY
sudo env -i PATH=/usr/bin:/bin IV_DISPOSABLE_CI=1 GITHUB_ACTIONS=true RUNNER_ENVIRONMENT=github-hosted /usr/bin/python3 -I -B "$dashboard/deploy/iv-backtesting/ci_http_acceptance.py" | tee "$RUNNER_TEMP/iv-dashboard-real-systemd.json"
