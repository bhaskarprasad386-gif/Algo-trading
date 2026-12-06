"""Read-only, sanitized production certificate scheduler inventory."""
import json
import os
import re
import subprocess
from pathlib import Path

IP = "82.41.67.22"
KNOWN_TIMERS = {
    "algo-ip-cert-renew.timer", "certbot-ip-renew.timer",
    "certbot.timer", "snap.certbot.renew.timer",
}
RENEWAL_NAME = re.compile(r"certbot|letsencrypt|acme|cert.*renew|renew.*cert", re.I)
UNIT = re.compile(r"[A-Za-z0-9_.@:\\-]+\.(?:timer|service)")
TIMER_PROPERTIES = (
    "Id", "LoadState", "ActiveState", "SubState", "UnitFileState",
    "NextElapseUSecRealtime", "LastTriggerUSec", "Triggers", "TimersCalendar",
    "Persistent", "RandomizedDelayUSec",
)
SERVICE_PROPERTIES = ("Id", "LoadState", "ActiveState", "SubState", "Result", "ExecMainStatus")


def command(args, required=True):
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=15)
    except (OSError, subprocess.TimeoutExpired):
        if required:
            raise RuntimeError("COMMAND_UNAVAILABLE") from None
        return ""
    if result.returncode and required:
        raise RuntimeError("COMMAND_FAILED")
    return result.stdout if result.returncode == 0 else ""


def timer_names(text):
    result = set()
    for row in text.splitlines():
        fields = row.split()
        if fields and UNIT.fullmatch(fields[0]) and fields[0].endswith(".timer"):
            if RENEWAL_NAME.search(fields[0]):
                result.add(fields[0])
    return result


def service_names(text):
    return sorted({value for value in text.split()
                   if UNIT.fullmatch(value) and value.endswith(".service")})


def summarize_execstart(text):
    # Never emit raw ExecStart, environment, credentials, hook arguments,
    # or configuration file contents to Actions logs.
    certbot = bool(re.search(r"(?:^|[=/\s])certbot\s+renew(?:\s|;|$)", text))
    targets = re.findall(r"(?:^|\s)--cert-name(?:=|\s+)([^\s;]+)", text)
    if not certbot:
        scope = "NOT_DIRECT_CERTBOT_RENEW"
    elif not targets:
        scope = "ALL_OR_UNSPECIFIED"
    elif targets == [IP]:
        scope = "PRODUCTION_IP"
    else:
        scope = "OTHER_OR_MULTIPLE"
    return {
        "direct_certbot_renew": certbot,
        "certificate_scope": scope,
        "nginx_reload_mentioned": bool(re.search(r"reload[-_ ]nginx|reload\s+nginx|nginx.*reload", text, re.I)),
        "directory_hooks_disabled": "--no-directory-hooks" in text,
    }


def properties(unit, names):
    args = ["systemctl", "show", "--no-pager", unit]
    for name in names:
        args.extend(("-p", name))
    raw = command(args, required=False)
    return {key: value for line in raw.splitlines() for key, sep, value in [line.partition("=")]
            if sep and key in names}


def emit(kind, value):
    print(kind + "=" + json.dumps(value, sort_keys=True, ensure_ascii=True), flush=True)


def main():
    active = timer_names(command(["systemctl", "list-units", "--type=timer",
                                  "--state=active", "--plain", "--no-legend"]))
    enabled = timer_names(command(["systemctl", "list-unit-files", "--type=timer",
                                   "--state=enabled", "--no-legend"]))
    installed = timer_names(command(["systemctl", "list-unit-files", "--type=timer", "--no-legend"]))
    emit("ACME_ACTIVE_TIMERS", sorted(active))
    emit("ACME_ENABLED_TIMERS", sorted(enabled))
    emit("ACME_INSTALLED_TIMERS", sorted(installed))
    for timer in sorted(active | enabled | installed | KNOWN_TIMERS):
        data = properties(timer, TIMER_PROPERTIES)
        emit("ACME_TIMER", {"name": timer, **data})
        for service in service_names(data.get("Triggers", "")):
            metadata = properties(service, SERVICE_PROPERTIES)
            execstart = command(["systemctl", "show", "--no-pager", service,
                                 "-p", "ExecStart", "--value"], required=False)
            emit("ACME_SERVICE", {"timer": timer, "service": service, **metadata,
                                  **summarize_execstart(execstart)})
    config = Path("/etc/letsencrypt/renewal") / f"{IP}.conf"
    cert = Path("/etc/letsencrypt/live") / IP / "cert.pem"
    if config.is_file():
        values = {}
        for line in config.read_text(errors="replace").splitlines():
            key, sep, value = line.strip().partition("=")
            if sep and key.strip() in {"authenticator", "server", "preferred_profile", "profile"}:
                values[key.strip()] = value.strip()
        emit("CERTIFICATE_LINEAGE", {
            "present": True,
            "webroot": values.get("authenticator") == "webroot",
            "production_acme": values.get("server") == "https://acme-v02.api.letsencrypt.org/directory",
            "shortlived_profile": "shortlived" in {values.get("preferred_profile"), values.get("profile")},
        })
    else:
        emit("CERTIFICATE_LINEAGE", {"present": False})
    if cert.is_file():
        dates = command(["openssl", "x509", "-in", str(cert), "-noout", "-dates"])
        emit("CERTIFICATE_DATES", dict(line.split("=", 1) for line in dates.splitlines()
                                       if line.startswith(("notBefore=", "notAfter="))))
    emit("KNOWN_NGINX_RELOAD_HOOK_EXECUTABLE", os.access("/etc/letsencrypt/renewal-hooks/deploy/reload-nginx.sh", os.X_OK))
    print("CERTIFICATE_SCHEDULER_AUDIT=PASS", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError):
        raise SystemExit("CERTIFICATE_SCHEDULER_AUDIT_FAILED")
