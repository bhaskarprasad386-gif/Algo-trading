#!/bin/bash
set -euo pipefail
cd /opt/Algo-Trading
export TZ=Asia/Kolkata
unit=algo-trading.service
conf=/etc/systemd/system/algo-trading.service.d/95-retention-morning.conf
rev=561bc4fa8e1e7e320daa67acaecd78d79091fde4
early() { [[ $(date +%H%M) < 0630 ]] || { echo DEFER_TO_BEFORE_0630_IST; exit 1; }; }
early
test ! -e "$conf" && test ! -L "$conf" || { echo CHECK_EXISTING_OVERRIDE; exit 1; }
systemctl is-active --quiet "$unit"
systemctl is-active --quiet algo-drive-snapshot.timer
if systemctl is-active --quiet algo-drive-retire.timer || systemctl is-enabled --quiet algo-drive-retire.timer; then echo OFFLINE_TIMER_CONFLICT; exit 1; fi
pid=$(systemctl show "$unit" -p MainPID --value)
grep -zqx ALGO_JOURNAL_RETENTION=audit "/proc/$pid/environ"
git diff --quiet HEAD -- backend/app deploy || { echo LOCAL_CHANGES; exit 1; }
case $(git rev-parse HEAD) in
411d36e6d1172120a321b081cedcf0ab3574a441|"$rev") ;;
*) echo UNEXPECTED_VERSION; exit 1 ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
git archive "$rev" backend/app deploy/offline_retention deploy/test_morning_retention.py | tar -x -C "$tmp"
(
cd "$tmp"
echo '522c483f9824f6d32c462638a380208f0b588e2c66a5aa61c805de94e2523516  backend/app/market_data/journal_retention.py
530de1da2c0af58ba0f2f2ff760841980b34659b355eaee13619a11df01340bc  deploy/offline_retention/prepare.py' | sha256sum -c -
python3 -I deploy/test_morning_retention.py
cd backend
/opt/Algo-Trading/.venv/bin/python -m unittest app.market_data.tests.test_journal_retention
) > "$tmp/tests" 2>&1 || { tail -20 "$tmp/tests"; exit 1; }
grep '^Ran ' "$tmp/tests"
early
git merge --ff-only "$rev"
rollback() {
  trap - ERR
  rm -f "$conf"
  systemctl daemon-reload
  systemctl restart "$unit"
  echo MORNING_OVERRIDE_REMOVED_CHECK_BACKEND
  exit 1
}
trap rollback ERR
printf '%s\n' '[Service]' 'Environment="ALGO_JOURNAL_RETENTION=audit"' 'Environment="ALGO_RETENTION_0815=1"' > "$conf"
systemctl daemon-reload
systemctl restart "$unit"
inv=$(systemctl show "$unit" -p InvocationID --value)
for n in {1..45}; do
  sleep 2
  if curl -fsS --max-time 2 http://127.0.0.1:8000/health/live 2>/dev/null | grep -Eq '"status"[[:space:]]*:[[:space:]]*"ok"' &&
     journalctl "_SYSTEMD_INVOCATION_ID=$inv" --no-pager -g 'RETENTION_SCHEDULE_IST' -n 1 | grep 'RETENTION_SCHEDULE_IST' &&
     systemctl is-active --quiet "$unit"; then
    trap - ERR
    echo MORNING_RETENTION_ENABLED
    exit 0
  fi
done
rollback
