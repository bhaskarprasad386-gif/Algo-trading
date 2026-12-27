"""One-time staging challenge verification; never renew or reload production."""
import hashlib
import os
import re
import shutil
import socket
import ssl
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

IP = "109.122.43.73"
IST = ZoneInfo("Asia/Kolkata")
STAGING = "https://acme-staging-v02.api.letsencrypt.org/directory"
PRODUCTION = "https://acme-v02.api.letsencrypt.org/directory"
TIMER = "certbot-renew.timer"
SERVICE = "certbot-renew.service"
LIVE = Path("/etc/letsencrypt/live") / IP
CONFIG = Path("/etc/letsencrypt/renewal") / f"{IP}.conf"
RUNTIMES = ("nginx.service", "algo-trading.service", "algo-frontend.service")
TIMEOUT = 300
GUARD_SECONDS = 420


class VerificationError(Exception):
    pass


def require(value, code):
    if not value:
        raise VerificationError(code)


def market_window(instant):
    local = instant.astimezone(IST)
    return local.weekday() < 5 and 915 <= local.hour * 100 + local.minute < 1545


def allowed_window(now):
    return not market_window(now) and not market_window(now + timedelta(seconds=GUARD_SECONDS))


def command(args, timeout=15):
    try:
        return subprocess.run(args, capture_output=True, text=True, timeout=timeout,
                              env=dict(os.environ, LC_ALL="C"))
    except subprocess.TimeoutExpired:
        raise VerificationError("COMMAND_TIMEOUT") from None
    except OSError:
        raise VerificationError("COMMAND_UNAVAILABLE") from None


def output(args, failure):
    result = command(args)
    require(result.returncode == 0, failure)
    return result.stdout.strip()


def property_value(unit, name):
    return output(["systemctl", "show", unit, "--value", "-p", name], "SYSTEMD_QUERY_FAILED")


def next_trigger_seconds(value, now):
    for name, zone in (("IST", IST), ("UTC", ZoneInfo("UTC"))):
        if value.endswith(" " + name):
            try:
                parsed = datetime.strptime(value[:-len(name)-1], "%a %Y-%m-%d %H:%M:%S").replace(tzinfo=zone)
                return (parsed - now).total_seconds()
            except ValueError:
                break
    raise VerificationError("NEXT_TIMER_TIMESTAMP_UNCONFIRMED")


def assert_idle_scheduler(now):
    require(property_value(TIMER, "ActiveState") == "active", "SCHEDULER_NOT_ACTIVE")
    require(property_value(TIMER, "UnitFileState") == "enabled", "SCHEDULER_NOT_ENABLED")
    require(property_value(TIMER, "Triggers") == SERVICE, "SCHEDULER_TARGET_CHANGED")
    require(property_value(SERVICE, "ActiveState") == "inactive", "SCHEDULER_CURRENTLY_RUNNING")
    require(property_value(SERVICE, "Result") == "success", "LAST_SCHEDULED_CHECK_FAILED")
    require(next_trigger_seconds(property_value(TIMER, "NextElapseUSecRealtime"), now) > GUARD_SECONDS,
            "SCHEDULER_CHECK_TOO_CLOSE")


def assert_lineage(text):
    fields = {}
    allowed = {"authenticator", "installer", "server", "preferred_profile", "profile",
               "pre_hook", "post_hook", "run_deploy_hooks"}
    for row in text.splitlines():
        key, sep, value = row.strip().partition("=")
        if sep and key.strip() in allowed:
            fields[key.strip()] = value.strip()
    require(fields.get("authenticator") == "webroot", "NON_WEBROOT_AUTHENTICATOR")
    require(fields.get("installer", "").lower() in {"", "none"}, "UNSAFE_INSTALLER")
    require(fields.get("server") == PRODUCTION, "NON_PRODUCTION_LINEAGE")
    require("shortlived" in {fields.get("preferred_profile"), fields.get("profile")}, "SHORTLIVED_PROFILE_UNCONFIRMED")
    for hook in ("pre_hook", "post_hook"):
        require(fields.get(hook, "").lower() in {"", "none", "/bin/true", "/usr/bin/true", "true"},
                "SAVED_LIFECYCLE_HOOK_UNCONFIRMED")
    require(fields.get("run_deploy_hooks", "").lower() in {"", "false", "0", "none"},
            "SAVED_DEPLOY_HOOK_EXECUTION_ENABLED")


def certbot_command(executable):
    return [executable, "renew", "--config", "/dev/null", "--cert-name", IP,
            "--dry-run", "--server", STAGING, "--non-interactive",
            "--no-directory-hooks", "--pre-hook", "/bin/true",
            "--post-hook", "/bin/true", "--deploy-hook", "/bin/true"]


def local_fingerprint():
    der = ssl.PEM_cert_to_DER_cert((LIVE / "cert.pem").read_text())
    return hashlib.sha256(der).hexdigest()


def public_fingerprint():
    context = ssl.create_default_context()
    with socket.create_connection((IP, 443), timeout=8) as raw:
        with context.wrap_socket(raw, server_hostname=IP) as secured:
            return hashlib.sha256(secured.getpeercert(binary_form=True)).hexdigest()


def service_identities():
    state = {}
    for unit in RUNTIMES:
        require(property_value(unit, "ActiveState") == "active", "RUNTIME_NOT_ACTIVE")
        pid = property_value(unit, "MainPID")
        require(pid.isdigit() and int(pid) > 0, "RUNTIME_PID_UNCONFIRMED")
        state[unit] = (pid, property_value(unit, "ActiveEnterTimestampMonotonic"))
    return state


def classify_failure(text):
    tokens = (
        ("RATE_LIMIT", r"rate.?limit|too many requests"),
        ("LOCK_BUSY", r"another instance|lock.*held|locked"),
        ("HTTP_CHALLENGE_FAILED", r"unauthorized|invalid response|challenge failed|failed to authenticate"),
        ("NETWORK_OR_TIMEOUT", r"connection refused|connection reset|timeout|timed out"),
        ("PROFILE_OR_CLIENT_UNSUPPORTED", r"unsupported|unrecognized arguments|invalid profile|profile.*not"),
    )
    for category, pattern in tokens:
        if re.search(pattern, text, re.I):
            return category
    return "CERTBOT_NONZERO_EXIT"


def successful_simulation(text):
    return bool(re.search(r"all simulated renewals succeeded|simulated renewal.*succeeded", text, re.I))


def main():
    require(os.geteuid() == 0, "ROOT_REQUIRED")
    now = datetime.now(IST)
    require(allowed_window(now), "MARKET_HOURS_DEFERRED")
    assert_idle_scheduler(now)
    require(CONFIG.is_file() and (LIVE / "cert.pem").is_file(), "LINEAGE_MISSING")
    assert_lineage(CONFIG.read_text())
    certbot = shutil.which("certbot")
    require(certbot, "CERTBOT_NOT_INSTALLED")
    before = local_fingerprint()
    require(public_fingerprint() == before, "PUBLIC_LOCAL_CERTIFICATE_MISMATCH_BEFORE")
    identities = service_identities()
    # Recheck immediately before making the staging-only ACME request.
    now = datetime.now(IST)
    require(allowed_window(now), "MARKET_HOURS_DEFERRED")
    assert_idle_scheduler(now)
    print("ACME_STAGING_PREFLIGHT=PASS", flush=True)
    result = None
    failure = None
    try:
        result = command(certbot_command(certbot), timeout=TIMEOUT)
    except VerificationError as exc:
        failure = str(exc)
    finally:
        # Always re-check production, including after nonzero exit or timeout.
        require(local_fingerprint() == before, "PRODUCTION_CERTIFICATE_CHANGED")
        require(public_fingerprint() == before, "SERVED_CERTIFICATE_CHANGED")
        require(service_identities() == identities, "PRODUCTION_SERVICE_IDENTITY_CHANGED")
        print("PRODUCTION_CERTIFICATE_UNCHANGED=PASS", flush=True)
        print("PRODUCTION_SERVICE_IDENTITIES_UNCHANGED=PASS", flush=True)
    require(failure is None, failure)
    if result.returncode != 0:
        raise VerificationError(classify_failure(result.stdout + result.stderr))
    require(successful_simulation(result.stdout + result.stderr), "SIMULATION_SUCCESS_MARKER_UNCONFIRMED")
    print("ACME_STAGING_DRY_RUN=PASS", flush=True)
    print("REAL_CERTIFICATE_ISSUANCE=NOT_REQUESTED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (VerificationError, OSError, ValueError) as exc:
        # Only our fixed diagnostic categories are safe for public logs.
        category = str(exc) if isinstance(exc, VerificationError) else "LOCAL_OR_TLS_CHECK_FAILED"
        print("ACME_STAGING_DRY_RUN=FAIL:" + category, flush=True)
        raise SystemExit(1)
