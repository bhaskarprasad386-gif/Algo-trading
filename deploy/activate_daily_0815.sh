#!/bin/bash
set -euo pipefail
cd /opt/Algo-Trading
export TZ=Asia/Kolkata
unit=algo-trading.service
conf=/etc/systemd/system/algo-trading.service.d/95-retention-morning.conf
rev=cea91337e3cdaeb1d23db13838f39acf525cd10e
early() { [[ $(date +%H%M) < 0630 ]] || { echo DEFER_TO_BEFORE_0630_IST; exit 1; }; }
action=${1:-stage}
[[ $action == stage || $action == activate ]] || exit 2
if [[ $action == activate ]]; then
    early
    [[ $(date +%F) == 2026-12-19 && $(date +%H%M) < 0430 ]] || exit 1
fi
test ! -e "$conf" && test ! -L "$conf" || { echo CHECK_EXISTING_OVERRIDE; exit 1; }
systemctl is-active --quiet "$unit"
systemctl is-active --quiet algo-drive-snapshot.timer
if systemctl is-active --quiet algo-drive-retire.timer || systemctl is-enabled --quiet algo-drive-retire.timer; then echo OFFLINE_TIMER_CONFLICT; exit 1; fi
for name in algo-history-retention algo-drive-retire; do
    [[ $(systemctl show "$name.timer" -p UnitFileState --value) == disabled ]]
    for ext in service timer; do
        [[ $(systemctl show "$name.$ext" -p ActiveState --value) == inactive ]]
    done
done
systemctl is-active --quiet algo-drive-alerts.timer
systemctl is-active --quiet algo-drive-retry.timer
curl -fsS --max-time 4 http://127.0.0.1:8000/health/live | grep -Eq '"status"[[:space:]]*:[[:space:]]*"ok"'
pid=$(systemctl show "$unit" -p MainPID --value)
grep -zqx ALGO_JOURNAL_RETENTION=audit "/proc/$pid/environ"
git diff --quiet HEAD -- || { echo LOCAL_CHANGES; exit 1; }
case $(git rev-parse HEAD) in
411d36e6d1172120a321b081cedcf0ab3574a441|"$rev") ;;
*) echo UNEXPECTED_VERSION; exit 1 ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
git archive "$rev" backend/app deploy/offline_retention deploy/test_morning_retention.py | tar -x -C "$tmp"
(
cd "$tmp" || exit 1
# The subshell is in an OR list, so every gate needs an explicit exit.
sha256sum -c - <<'CHECKSUMS' || exit 1
ddd4f1886a67d7b3426cb1c3395968e7079f7dcc88e00baa6c3e410690c96fb4  backend/app/market_data/journal_retention.py
2edf12c991d23969609598d446357abe66f44702a2c9ebaa1d16c1c53f0d0494  backend/app/market_data/shared_index_consumer_hub.py
cbad7fbdc304ed71ae9b1675181f3034af4f9967330a391953a7fe4d995c225b  deploy/offline_retention/prepare.py
f64a1321c4e03f8381fcba499d40ca77a010472dfbc1380eea853a28523f16ac  deploy/offline_retention/retire.py
0c2fc92ec1852c31121c071b45e66b0a30ab614c7c4dc9f9d2ffcae42990c63c  deploy/offline_retention/morning_physical_evidence.py
dfe354f6a8ad533fcad42378d6872a86f6f6ed8774c9b6af98962710923ad120  deploy/offline_retention/morning_production_adapter.py
0bc971c7a6c3ff9370e7242b3b60cf18684c7c25557f669898fdb8d5ca0a7966  deploy/offline_retention/morning_full_restore.py
4e731a52f8cbfe72fbda1ea8ba07066511fd344a0dc7d721cb755dff6345f9d1  deploy/offline_retention/morning_remote_readback.py
CHECKSUMS
python3 -I deploy/test_morning_retention.py || exit 1
python3 -I -m unittest discover -s deploy/offline_retention -p 'test_morning_*.py' || exit 1
cd backend || exit 1
/opt/Algo-Trading/.venv/bin/python -m unittest app.market_data.tests.test_journal_retention || exit 1
) > "$tmp/tests" 2>&1 || { tail -20 "$tmp/tests"; exit 1; }
grep '^Ran ' "$tmp/tests"
if [[ $action == stage ]]; then
    [[ $(date +%F) == 2026-12-18 ]] || { echo CHECK_ACTIVATION_DATE; exit 1; }
    dest=/usr/local/sbin/algo-activate-daily-0815
    stem=/etc/systemd/system/algo-activate-daily-0815
    cat > "$tmp/activate.service" <<EOF
[Unit]
Description=Enable verified morning journal retention once
After=network-online.target
[Service]
Type=oneshot
TimeoutStartSec=15min
ExecStart=/bin/bash $dest activate
EOF
    cat > "$tmp/activate.timer" <<EOF
[Unit]
Description=One-time pre-open activation for verified daily cleanup
[Timer]
OnCalendar=2026-12-19 03:15:00 Asia/Kolkata
Persistent=false
AccuracySec=5s
[Install]
WantedBy=timers.target
EOF
    systemd-analyze verify "$tmp/activate.service" "$tmp/activate.timer"
    put() {
        if [[ -e "$2" || -L "$2" ]]; then
            [[ ! -L "$2" ]] && cmp "$1" "$2" || return 1
        else
            install -m "$3" "$1" "$2"
        fi
    }
    put "$0" "$dest" 0700
    put "$tmp/activate.service" "$stem.service" 0644
    put "$tmp/activate.timer" "$stem.timer" 0644
    systemctl daemon-reload
    systemctl enable --now algo-activate-daily-0815.timer
    systemctl is-active --quiet algo-activate-daily-0815.timer
    systemctl show algo-activate-daily-0815.timer -p NextElapseUSecRealtime
    echo ACTIVATION_SCHEDULED
    exit 0
fi
early
[[ $(date +%H%M) < 0430 ]]
git merge --ff-only "$rev"
[[ $(git rev-parse HEAD) == "$rev" ]] || { echo REVISION_MISMATCH; exit 1; }
rollback() {
  trap - ERR
  rm -f "$conf"
  systemctl daemon-reload
  systemctl restart "$unit"
  echo MORNING_OVERRIDE_REMOVED_CHECK_BACKEND
  exit 1
}
install -d -m 0755 "$(dirname "$conf")"
trap rollback ERR
printf '%s\n' '[Service]' 'Environment="ALGO_JOURNAL_RETENTION=audit"' 'Environment="ALGO_RETENTION_0815=1"' 'Environment="ALGO_RETENTION_DAILY=1"' > "$conf"
systemctl daemon-reload
systemctl restart "$unit"
inv=$(systemctl show "$unit" -p InvocationID --value)
for n in {1..45}; do
  sleep 2
  if curl -fsS --max-time 2 http://127.0.0.1:8000/health/live 2>/dev/null | grep -Eq '"status"[[:space:]]*:[[:space:]]*"ok"' &&
     journalctl "_SYSTEMD_INVOCATION_ID=$inv" --no-pager -g 'RETENTION_SCHEDULE_IST' -n 1 | grep 'RETENTION_SCHEDULE_IST verify=07:00 delete=08:15' &&
     systemctl is-active --quiet "$unit"; then
    pid=$(systemctl show "$unit" -p MainPID --value)
    grep -zqx ALGO_RETENTION_DAILY=1 "/proc/$pid/environ"
    trap - ERR
    echo MORNING_RETENTION_ENABLED
    exit 0
  fi
done
rollback
