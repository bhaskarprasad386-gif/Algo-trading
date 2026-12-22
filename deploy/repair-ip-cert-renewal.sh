#!/usr/bin/env bash
# Explicitly authorized, certificate-only operation. Never edit Nginx routing.
set -Eeuo pipefail

IP=109.122.43.73
SERVICE=algo-ip-cert-renew.service
TIMER=algo-ip-cert-renew.timer
EXISTING_TIMER=certbot-renew.timer
EXISTING_SERVICE=certbot-renew.service

safe_executable() {
  local executable
  executable=$(command -v "$1") || return 1
  [[ "$executable" =~ ^/[a-zA-Z0-9_./-]+$ && -x "$executable" ]] || return 1
  printf '%s\n' "$executable"
}

market_window() {
  local day="$1" hhmm="$2"
  [[ "$day" =~ ^[1-7]$ && "$hhmm" =~ ^[0-9]{4}$ ]] || return 2
  [[ "$day" -le 5 && $((10#$hhmm)) -ge 915 && $((10#$hhmm)) -lt 1545 ]]
}

render_units() {
  local target="$1" certbot="$2" nginx="$3" systemctl="$4" flock="$5"
  cat > "$target/$SERVICE" <<UNIT
[Unit]
Description=Renew only the Algo Trading IP certificate
After=network-online.target nginx.service
Wants=network-online.target

[Service]
Type=oneshot
TimeoutStartSec=300
ExecStart=$flock -n /run/lock/algo-ip-cert-renew.lock $certbot renew --config /dev/null --cert-name $IP --non-interactive --quiet --server https://acme-v02.api.letsencrypt.org/directory --no-directory-hooks --pre-hook /bin/true --post-hook /bin/true --deploy-hook "$nginx -t && $systemctl reload nginx"
UNIT
  # 00:00 / 12:00 UTC = 05:30 / 17:30 IST. No persistent catch-up during
  # a market session following a reboot; the next check occurs within 12h.
  cat > "$target/$TIMER" <<UNIT
[Unit]
Description=Check Algo Trading short-lived IP certificate twice daily

[Timer]
OnCalendar=*-*-* 00,12:00:00 UTC
RandomizedDelaySec=20min
Persistent=false
Unit=$SERVICE

[Install]
WantedBy=timers.target
UNIT
}

fail() { echo "CERT_RENEWAL_REPAIR_FAILED=$1" >&2; exit 1; }

strict_routes() {
  local health route
  health=$(curl -q --proto '=https' --silent --show-error --connect-timeout 5 --max-time 12 -o /dev/null -w '%{http_code}' "https://$IP/health") || return 1
  [[ "$health" == 200 ]] || return 1
  route=$(curl -q --proto '=https' --silent --show-error --connect-timeout 5 --max-time 12 -o /dev/null -w '%{http_code} %{content_type}' "https://$IP/strategies/iv-skew-flip") || return 1
  [[ "$route" == '200 text/html'* ]]
}

rollback_repair() {
  local status=$?
  trap - EXIT
  if [[ "$committed" != 1 && ( "$created_service" == 1 || "$created_timer" == 1 ) ]]; then
    if [[ "$created_timer" == 1 ]]; then
      "$REPAIR_SYSTEMCTL" disable --now "$TIMER" >/dev/null 2>&1 || true
      rm -f -- "$timer_path"
    fi
    if [[ "$created_service" == 1 ]]; then rm -f -- "$service_path"; fi
    "$REPAIR_SYSTEMCTL" daemon-reload >/dev/null 2>&1 || true
    echo "NEW_TIMER_INSTALL_ROLLED_BACK"
  fi
  rm -rf -- "$tmp"
  exit "$status"
}

# Only adopt the specific scheduler observed by the production audit. Never
# disable or modify it, its service, or its hooks. This validates configured
# renewal, not a future certificate issuance or a new ACME challenge.
verify_existing_scheduler() {
  local systemctl="$1" hook="$2" start next hook_action
  "$systemctl" is-active --quiet "$EXISTING_TIMER" || fail EXISTING_TIMER_NOT_ACTIVE
  "$systemctl" is-enabled --quiet "$EXISTING_TIMER" || fail EXISTING_TIMER_NOT_ENABLED
  [[ "$("$systemctl" show "$EXISTING_TIMER" --value -p Triggers)" == "$EXISTING_SERVICE" ]] || fail EXISTING_TIMER_TARGET_MISMATCH
  [[ "$("$systemctl" show "$EXISTING_SERVICE" --value -p LoadState)" == loaded ]] || fail EXISTING_SERVICE_NOT_LOADED
  start=$("$systemctl" show "$EXISTING_SERVICE" --value -p ExecStart)
  [[ "$start" =~ (^|[/[:space:]=])certbot[[:space:]]+renew([[:space:];]|$) ]] || fail EXISTING_SERVICE_NOT_CERTBOT_RENEW
  # An unscoped production Certbot renew covers the already validated IP
  # lineage. Do not assume alternate config, staging or hook suppression.
  [[ ! "$start" =~ --(dry-run|staging|test-cert|force-renewal|no-directory-hooks|server|config|cert-name)([=[:space:];]|$) ]] || fail EXISTING_SERVICE_SCOPE_UNCONFIRMED
  [[ -x "$hook" ]] || fail EXISTING_NGINX_RELOAD_HOOK_MISSING
  hook_action=$(awk '!/^[[:space:]]*#/ && NF {print}' "$hook")
  [[ "$hook_action" != *$'\n'* ]] &&
    printf '%s\n' "$hook_action" |
    grep -Eq '^[[:space:]]*((/usr/sbin/)?nginx[[:space:]]+-t[[:space:]]*&&[[:space:]]*)?((/usr/bin/|/bin/)?systemctl)[[:space:]]+reload[[:space:]]+nginx(\.service)?[[:space:]]*$' ||
    fail EXISTING_NGINX_RELOAD_HOOK_UNCONFIRMED
  [[ "$("$systemctl" show "$EXISTING_SERVICE" --value -p Result)" == success &&
     "$("$systemctl" show "$EXISTING_SERVICE" --value -p ExecMainStatus)" == 0 ]] || fail EXISTING_SERVICE_LAST_RESULT_UNCONFIRMED
  next=$("$systemctl" show "$EXISTING_TIMER" --value -p NextElapseUSecRealtime)
  [[ -n "$next" && "$next" != n/a ]] || fail EXISTING_TIMER_NEXT_RUN_UNKNOWN
  echo "CERT_RENEWAL_TIMER=EXISTING_ACTIVE_ENABLED"
  echo "CERT_RENEWAL_EXISTING_VALIDATION=PASS"
  "$systemctl" show "$EXISTING_TIMER" -p NextElapseUSecRealtime -p LastTriggerUSec
  echo "CERTBOT_ACME_DRY_RUN=NOT_RUN_EXISTING_TIMER"
  echo "CERT_RENEWAL_REPAIR=NOT_REQUIRED"
}

apply_repair() {
  [[ "$(id -u)" == 0 ]] || fail ROOT_PRIVILEGES_REQUIRED
  local day hhmm
  day=$(TZ=Asia/Kolkata date +%u)
  hhmm=$(TZ=Asia/Kolkata date +%H%M)
  [[ "$day" =~ ^[1-7]$ && "$hhmm" =~ ^[0-9]{4}$ ]] || fail IST_CLOCK_INVALID
  if market_window "$day" "$hhmm"; then
    fail MARKET_HOURS_DEFERRED
  fi

  local certbot nginx systemctl flock
  certbot=$(safe_executable certbot) || fail CERTBOT_NOT_INSTALLED
  nginx=$(safe_executable nginx) || fail NGINX_NOT_INSTALLED
  systemctl=$(safe_executable systemctl) || fail SYSTEMCTL_NOT_INSTALLED
  flock=$(safe_executable flock) || fail FLOCK_NOT_INSTALLED
  command -v systemd-analyze >/dev/null || fail SYSTEMD_ANALYZE_NOT_INSTALLED
  local config="/etc/letsencrypt/renewal/$IP.conf"
  local cert="/etc/letsencrypt/live/$IP/cert.pem"
  local chain="/etc/letsencrypt/live/$IP/chain.pem"
  [[ -r "$config" && -r "$cert" && -r "$chain" ]] || fail CERTIFICATE_LINEAGE_MISSING
  # Only the already-issued, trusted webroot certificate is eligible. Avoid
  # standalone/nginx installer plugins that could modify a running webserver.
  grep -Eq '^[[:space:]]*authenticator[[:space:]]*=[[:space:]]*webroot[[:space:]]*$' "$config" || fail NON_WEBROOT_AUTHENTICATOR
  if grep -Eq '^[[:space:]]*installer[[:space:]]*=' "$config" &&
     ! grep -Eq '^[[:space:]]*installer[[:space:]]*=[[:space:]]*(None|none)?[[:space:]]*$' "$config"; then
    fail UNSAFE_INSTALLER_PLUGIN
  fi
  grep -Eq '^[[:space:]]*server[[:space:]]*=[[:space:]]*https://acme-v02\.api\.letsencrypt\.org/directory[[:space:]]*$' "$config" || fail NON_PRODUCTION_ACME_LINEAGE
  openssl verify -verify_ip "$IP" -CApath /etc/ssl/certs -untrusted "$chain" "$cert" >/dev/null 2>&1 || fail EXISTING_CERTIFICATE_NOT_TRUSTED
  "$systemctl" is-active --quiet nginx.service || fail NGINX_INACTIVE
  "$nginx" -t >/dev/null 2>&1 || fail NGINX_CONFIG_INVALID
  strict_routes || fail EXISTING_HTTPS_OR_FRONTEND_UNHEALTHY
  echo "CERT_RENEWAL_PREFLIGHT=PASS"

  # Refuse to race another known ACME scheduler. Never disable or replace
  # an existing timer, crontab, certificate lineage, or unit configuration.
  local active_timers enabled_timers active_acme enabled_acme adopt_existing=0
  active_timers=$("$systemctl" list-units --type=timer --state=active --plain --no-legend)
  enabled_timers=$("$systemctl" list-unit-files --type=timer --state=enabled --no-legend)
  active_acme=$(printf '%s\n' "$active_timers" | awk '{print $1}' | grep -Ei '(certbot|letsencrypt|acme|cert.*renew|renew.*cert)' | sort -u || true)
  enabled_acme=$(printf '%s\n' "$enabled_timers" | awk '{print $1}' | grep -Ei '(certbot|letsencrypt|acme|cert.*renew|renew.*cert)' | sort -u || true)
  if [[ "$active_acme" == "$EXISTING_TIMER" && "$enabled_acme" == "$EXISTING_TIMER" ]]; then
    adopt_existing=1
  else
    if printf '%s\n' "$active_acme" | grep -Fxv "$TIMER" | grep -q .; then
      fail ANOTHER_ACME_TIMER_ACTIVE
    fi
    if printf '%s\n' "$enabled_acme" | grep -Fxv "$TIMER" | grep -q .; then
      fail ANOTHER_ACME_TIMER_ENABLED
    fi
  fi
  [[ ! -e /etc/cron.d/certbot ]] || fail CERTBOT_CRON_ALREADY_PRESENT
  local schedule
  for schedule in /etc/crontab /etc/cron.d/*; do
    if [[ -f "$schedule" ]] && awk '!/^[[:space:]]*#/ {print}' "$schedule" | grep -Ei '(certbot|letsencrypt|acme\.sh)' >/dev/null; then
      fail SYSTEM_ACME_CRON_PRESENT
    fi
  done
  for schedule in /etc/cron.hourly/* /etc/cron.daily/* /etc/cron.weekly/* /etc/cron.monthly/*; do
    if [[ -x "$schedule" && "${schedule##*/}" =~ (certbot|letsencrypt|acme) ]]; then
      fail PERIODIC_ACME_CRON_PRESENT
    fi
  done
  if command -v crontab >/dev/null && crontab -l 2>/dev/null | grep -Ei '(certbot|letsencrypt|acme\.sh)' >/dev/null; then
    fail ROOT_ACME_CRON_PRESENT
  fi
  if [[ "$adopt_existing" == 1 ]]; then
    verify_existing_scheduler "$systemctl" /etc/letsencrypt/renewal-hooks/deploy/reload-nginx.sh
    strict_routes || fail POST_REPAIR_HTTPS_OR_FRONTEND_UNHEALTHY
    return
  fi
  # Held throughout validation and installation; scheduled service uses
  # this same lock to avoid overlap with a repair or another service run.
  exec 9>/run/lock/algo-ip-cert-renew.lock
  "$flock" -n 9 || fail RENEWAL_ALREADY_RUNNING

  # These variables deliberately have script scope: Bash unwinds function
  # locals before an EXIT trap runs on an errexit failure.
  REPAIR_SYSTEMCTL="$systemctl"
  created_service=0
  created_timer=0
  committed=0
  # Stage on the unit filesystem so exclusive hard links cannot overwrite
  # an administrator-created unit even if it appears during the repair.
  tmp=$(mktemp -d /etc/systemd/system/.algo-ip-renew.XXXXXX)
  service_path="/etc/systemd/system/$SERVICE"
  timer_path="/etc/systemd/system/$TIMER"
  trap rollback_repair EXIT
  render_units "$tmp" "$certbot" "$nginx" "$systemctl" "$flock"
  systemd-analyze verify "$tmp/$SERVICE" "$tmp/$TIMER" >/dev/null 2>&1 || fail SYSTEMD_UNIT_INVALID
  if [[ -e "$service_path" || -L "$service_path" || -e "$timer_path" || -L "$timer_path" ]]; then
    if [[ -f "$service_path" && -f "$timer_path" ]] &&
       cmp -s "$tmp/$SERVICE" "$service_path" && cmp -s "$tmp/$TIMER" "$timer_path" &&
       "$systemctl" is-active --quiet "$TIMER" && "$systemctl" is-enabled --quiet "$TIMER"; then
      committed=1
      echo "CERT_RENEWAL_TIMER=ALREADY_CONFIGURED"
      "$systemctl" show "$TIMER" -p NextElapseUSecRealtime -p LastTriggerUSec
      rm -rf -- "$tmp"
      trap - EXIT
      return
    fi
    fail EXISTING_UNIT_CONFLICT
  fi
  # Dry-run tries the ACME webroot challenge without replacing the real
  # certificate. Suppress all pre/post/deploy and directory hooks. Do not
  # emit raw ACME logs into this public repository's workflow logs.
  local fingerprint
  fingerprint=$(openssl x509 -in "$cert" -noout -fingerprint -sha256)
  if ! "$certbot" renew --config /dev/null --cert-name "$IP" --dry-run --non-interactive --no-directory-hooks \
       --pre-hook /bin/true --post-hook /bin/true --deploy-hook /bin/true >"$tmp/acme-dry-run.log" 2>&1; then
    fail ACME_DRY_RUN_FAILED
  fi
  [[ "$fingerprint" == "$(openssl x509 -in "$cert" -noout -fingerprint -sha256)" ]] || fail CERTIFICATE_CHANGED_DURING_DRY_RUN
  echo "CERTBOT_ACME_DRY_RUN=PASS"
  # Recheck file absence immediately before installation.
  [[ ! -e "$service_path" && ! -L "$service_path" && ! -e "$timer_path" && ! -L "$timer_path" ]] || fail UNIT_PATH_APPEARED
  chmod 0644 "$tmp/$SERVICE" "$tmp/$TIMER"
  ln -- "$tmp/$SERVICE" "$service_path"
  created_service=1
  ln -- "$tmp/$TIMER" "$timer_path"
  created_timer=1
  "$systemctl" daemon-reload
  "$systemctl" enable --now "$TIMER"
  "$systemctl" is-active --quiet "$TIMER" || fail TIMER_NOT_ACTIVE
  "$systemctl" is-enabled --quiet "$TIMER" || fail TIMER_NOT_ENABLED
  local next
  next=$("$systemctl" show "$TIMER" --value -p NextElapseUSecRealtime)
  [[ -n "$next" && "$next" != n/a ]] || fail TIMER_NEXT_RUN_UNKNOWN
  strict_routes || fail POST_REPAIR_HTTPS_OR_FRONTEND_UNHEALTHY
  committed=1
  echo "CERT_RENEWAL_TIMER=ACTIVE_ENABLED"
  "$systemctl" show "$TIMER" -p NextElapseUSecRealtime -p LastTriggerUSec
  echo "CERT_RENEWAL_REPAIR=PASS"
  rm -rf -- "$tmp"
  trap - EXIT
}

case "${1:-}" in
  --apply) apply_repair ;;
  --render-test)
    [[ $# -eq 2 && -d "$2" ]] || exit 2
    render_units "$2" /usr/bin/certbot /usr/sbin/nginx /usr/bin/systemctl /usr/bin/flock
    ;;
  --market-window-test)
    [[ $# -eq 3 ]] || exit 2
    market_window "$2" "$3"
    ;;
  *) echo "Explicit --apply is required" >&2; exit 2 ;;
esac
