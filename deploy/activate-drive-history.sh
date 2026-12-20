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
