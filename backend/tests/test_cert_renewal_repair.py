"""Offline safety contracts for the manual-only renewal repair."""
from pathlib import Path
import os
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy/repair-ip-cert-renewal.sh"
WORKFLOW = ROOT / ".github/workflows/vps-cert-renewal-repair.yml"
PIN_SCRIPT = ROOT / "deploy/prepare-renewal-ssh-known-hosts.sh"


class CertRenewalRepairTests(unittest.TestCase):
    def test_explicit_main_only_manual_authorization(self):
        source = WORKFLOW.read_text()
        self.assertIn("workflow_dispatch:", source)
        self.assertIn("github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main' && (inputs.confirm == 'YES_ENABLE_IP_RENEWAL' || inputs.confirm == 'YES_ENABLE_IP_RENEWAL_WITH_HISTORICAL_PIN')", source)
        self.assertIn("default: \"NO\"", source)
        self.assertIn("StrictHostKeyChecking=yes", source)
        self.assertIn("VPS_KNOWN_HOSTS:?", source)
        self.assertNotIn("ssh-keyscan", source)
        self.assertNotIn("--insecure", source)
        self.assertNotIn("curl -k", source)
        self.assertIn("deploy/iv-page-wss-probe.py", source)

    def test_dry_run_precedes_install_with_rollback_and_no_route_edits(self):
        source = SCRIPT.read_text()
        self.assertLess(source.index('CERTBOT_ACME_DRY_RUN=PASS'), source.index('systemctl" enable --now'))
        self.assertLess(source.index('NON_WEBROOT_AUTHENTICATOR'), source.index('CERTBOT_ACME_DRY_RUN=PASS'))
        self.assertIn('--dry-run --non-interactive --no-directory-hooks', source)
        self.assertIn('CERTIFICATE_CHANGED_DURING_DRY_RUN', source)
        self.assertIn('EXISTING_UNIT_CONFLICT', source)
        self.assertIn('ANOTHER_ACME_TIMER_ACTIVE', source)
        self.assertIn('ROOT_ACME_CRON_PRESENT', source)
        self.assertIn('ln -- "$tmp/$SERVICE" "$service_path"', source)
        self.assertIn('NEW_TIMER_INSTALL_ROLLED_BACK', source)
        self.assertIn('POST_REPAIR_HTTPS_OR_FRONTEND_UNHEALTHY', source)
        self.assertNotIn('/etc/nginx/', source)
        self.assertNotIn('--force-renewal', source)
        self.assertNotIn('curl -k', source)
        self.assertNotIn('systemctl restart', source)

    def test_generated_units_are_specific_safe_and_offmarket(self):
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["bash", str(SCRIPT), "--render-test", tmp], check=True)
            timer = (Path(tmp) / "algo-ip-cert-renew.timer").read_text()
            service = (Path(tmp) / "algo-ip-cert-renew.service").read_text()
        self.assertIn("OnCalendar=*-*-* 00,12:00:00 UTC", timer)
        self.assertIn("Persistent=false", timer)
        self.assertIn("RandomizedDelaySec=20min", timer)
        self.assertIn("Unit=algo-ip-cert-renew.service", timer)
        self.assertIn("renew --config /dev/null --cert-name 109.122.43.73", service)
        self.assertIn("--server https://acme-v02.api.letsencrypt.org/directory", service)
        self.assertIn("--no-directory-hooks", service)
        self.assertIn('--deploy-hook "/usr/sbin/nginx -t && /usr/bin/systemctl reload nginx"', service)
        self.assertIn("/run/lock/algo-ip-cert-renew.lock", service)
        self.assertNotIn("--force-renewal", service)
        self.assertNotIn("--dry-run", service)

    def test_market_guard(self):
        for day, hhmm, expect in [("1", "0914", 1), ("1", "0915", 0), ("5", "1544", 0),
                                  ("5", "1545", 1), ("6", "1000", 1), ("1", "bad", 2)]:
            result = subprocess.run(["bash", str(SCRIPT), "--market-window-test", day, hhmm])
            self.assertEqual(result.returncode, expect)

    def test_never_mutates_without_explicit_apply(self):
        result = subprocess.run(["bash", str(SCRIPT)], capture_output=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn(b"Explicit --apply is required", result.stderr)

    def test_rollback_survives_errexit_and_preserves_prior_units(self):
        # Execute only the extracted function definitions with fixture paths.
        # No systemctl or filesystem mutation outside this temp directory.
        definitions = SCRIPT.read_text().split('case "${1:-}" in', 1)[0]
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            for created_service, created_timer in [(1, 0), (1, 1), (0, 0)]:
                stage = root / "stage"
                stage.mkdir()
                for path in [root / "service", root / "timer"]:
                    path.write_text("fixture")
                harness = """
REPAIR_SYSTEMCTL=/bin/true
tmp="$1/stage"
service_path="$1/service"
timer_path="$1/timer"
created_service="$2"
created_timer="$3"
committed=0
trap rollback_repair EXIT
fail_inside_function() { local temporary="unwound"; false; }
fail_inside_function
"""
                result = subprocess.run(["bash", "-c", definitions + harness,
                                         "test", str(root), str(created_service), str(created_timer)],
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertFalse(stage.exists())
                self.assertEqual((root / "service").exists(), not created_service)
                self.assertEqual((root / "timer").exists(), not created_timer)


class CertRenewalSSHIdentityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        key = self.root / "fixture"
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "",
                        "-f", str(key)], check=True)
        self.key = " ".join(key.with_suffix(".pub").read_text().split()[:2])
        self.file = self.root / "known_hosts"

    def resolve(self, secret, host="vps-alias.example"):
        self.file.write_text(secret)
        return subprocess.run(["bash", str(PIN_SCRIPT), host, str(self.file)],
                              capture_output=True, text=True)

    def test_destination_pin_is_preferred(self):
        result = self.resolve(f"vps-alias.example {self.key}\n109.122.43.73 {self.key}\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "vps-alias.example")

    def test_canonical_ip_pin_with_different_ssh_destination(self):
        result = self.resolve(f"109.122.43.73 {self.key}\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "109.122.43.73")
        self.assertEqual(self.file.read_text(), f"109.122.43.73 {self.key}\n")

    def test_raw_verified_public_key_is_bound_to_production_ip(self):
        result = self.resolve(f"{self.key} trusted-vps-console\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "109.122.43.73")
        self.assertEqual(self.file.read_text(), f"109.122.43.73 {self.key}\n")

    def test_fail_closed_for_wrong_host_invalid_key_or_command(self):
        for secret in [f"unrelated.example {self.key}\n",
                       "109.122.43.73 ssh-ed25519 invalid\n",
                       "sudo cat /etc/ssh/ssh_host_ed25519_key.pub\n",
                       f"{self.key}\n{self.key}\n", "\n"]:
            with self.subTest(secret_type=secret.split()[0] if secret.strip() else "empty"):
                result = self.resolve(secret)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("VPS_KNOWN_HOSTS_INVALID_OR_UNMATCHED", result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertEqual(self.file.read_text(), secret)

    def test_workflow_never_falls_back_to_unverified_host_key(self):
        workflow = WORKFLOW.read_text()
        self.assertIn('HostKeyAlias="$host_alias"', workflow)
        self.assertIn("GlobalKnownHostsFile=/dev/null", workflow)
        self.assertIn("UpdateHostKeys=no", workflow)
        self.assertIn("StrictHostKeyChecking=yes", workflow)
        self.assertNotIn("ssh-keyscan", PIN_SCRIPT.read_text())
        self.assertNotIn("StrictHostKeyChecking=no", workflow)


HISTORICAL_PIN_SCRIPT = ROOT / "deploy/verify-renewal-historical-host-key.sh"


class HistoricalHostPinTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.keys = []
        for name in ("trusted", "other"):
            key_path = self.root / name
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "",
                            "-f", str(key_path)], check=True)
            pub = key_path.with_suffix(".pub")
            key = " ".join(pub.read_text().split()[:2])
            fingerprint = subprocess.check_output(
                ["ssh-keygen", "-lf", str(pub), "-E", "sha256"], text=True
            ).split()[1]
            self.keys.append((key, fingerprint))
        self.candidate = self.root / "candidate"
        self.output = self.root / "known_hosts"

    def verify(self, candidate, expected=None, host="109.122.43.73"):
        self.candidate.write_text(candidate)
        return subprocess.run(["bash", str(HISTORICAL_PIN_SCRIPT), "--verify-fixture",
                               host, expected or self.keys[0][1], str(self.candidate),
                               str(self.output)], capture_output=True, text=True)

    def test_matching_fingerprint_is_only_accepted_key(self):
        key = self.keys[0][0]
        result = self.verify(f"# scan comment\n109.122.43.73 {key}\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f"109.122.43.73 {key}\n")
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        self.assertIn("SSH_HISTORICAL_FINGERPRINT=PASS", result.stdout)

    def test_valid_but_different_key_rejected_without_writing(self):
        result = self.verify(f"109.122.43.73 {self.keys[1][0]}\n")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("FINGERPRINT_MISMATCH", result.stderr)
        self.assertFalse(self.output.exists())

    def test_malformed_duplicate_or_wrong_host_rejected(self):
        key = self.keys[0][0]
        for candidate in ("", f"other.example {key}\n",
                          f"109.122.43.73 {key}\n109.122.43.73 {key}\n",
                          "109.122.43.73 ssh-ed25519 invalid\n"):
            with self.subTest(candidate_type=candidate.split()[0] if candidate else "empty"):
                result = self.verify(candidate)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.output.exists())

    def test_live_scan_wrong_destination_fails_before_network(self):
        result = subprocess.run(["bash", str(HISTORICAL_PIN_SCRIPT), "--scan",
                                 "other.example", str(self.output)],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("DESTINATION_NOT_PRODUCTION_IP", result.stderr)
        self.assertFalse(self.output.exists())

    def test_live_scan_never_trusts_an_unpinned_network_key(self):
        # Replace only the network acquisition with a controlled fixture.
        # Production scan mode still uses its recorded fixed fingerprint.
        scanner = self.root / "ssh-keyscan"
        scanner.write_text("#!/bin/sh\nprintf '%s\\n' '109.122.43.73 " + self.keys[1][0] + "'\n")
        scanner.chmod(0o700)
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ["PATH"])
        result = subprocess.run(["bash", str(HISTORICAL_PIN_SCRIPT), "--scan",
                                 "109.122.43.73", str(self.output)], env=env,
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("FINGERPRINT_MISMATCH", result.stderr)
        self.assertFalse(self.output.exists())

    def test_wrong_expected_format_rejected(self):
        result = self.verify(f"109.122.43.73 {self.keys[0][0]}\n", "not-a-fingerprint")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("INVALID_EXPECTED_FINGERPRINT", result.stderr)
        self.assertFalse(self.output.exists())

    def test_production_pin_provenance_and_explicit_mode(self):
        source = HISTORICAL_PIN_SCRIPT.read_text()
        self.assertIn("SHA256:lznXsWf0bRvD/KLmwHiQYx7q0w5YPy8wXa8ZjYQwkIs", source)
        self.assertIn("new VPS trusted console during migration", source)
        self.assertLess(source.index('[[ "$measured" == "$expected" ]]'), source.index('> "$output"'))
        workflow = WORKFLOW.read_text()
        self.assertIn('YES_ENABLE_IP_RENEWAL_WITH_HISTORICAL_PIN)', workflow)
        self.assertIn('verify-renewal-historical-host-key.sh --scan "$VPS_HOST"', workflow)
        self.assertNotIn("--verify-fixture", workflow)
        self.assertIn("StrictHostKeyChecking=yes", workflow)
        self.assertIn("GlobalKnownHostsFile=/dev/null", workflow)
        self.assertIn("UpdateHostKeys=no", workflow)

class ExistingSchedulerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.hook = self.root / "reload-nginx.sh"
        self.hook.write_text("#!/bin/sh\nsystemctl reload nginx\n")
        self.hook.chmod(0o700)
        self.systemctl = self.root / "systemctl"
        self.systemctl.write_text("""#!/bin/bash
case "$1" in
  is-active|is-enabled) exit 0 ;;
  show)
    case "${!#}" in
      Triggers) echo "${FIXTURE_TRIGGER:-certbot-renew.service}" ;;
      LoadState) echo loaded ;;
      ExecStart) echo "${FIXTURE_EXEC:-argv[]=/usr/local/bin/certbot renew --quiet ; }" ;;
      Result) echo "${FIXTURE_RESULT:-success}" ;;
      ExecMainStatus) echo 0 ;;
      NextElapseUSecRealtime) echo 'Mon 2026-12-07 00:29:34 IST' ;;
      LastTriggerUSec) echo 'LastTriggerUSec=fixture' ;;
      *) exit 4 ;;
    esac
    ;;
  *) exit 99 ;; # no service mutation can be invoked by this fixture
esac
""")
        self.systemctl.chmod(0o700)

    def verify(self, **env):
        definitions = SCRIPT.read_text().split('case "${1:-}" in', 1)[0]
        return subprocess.run(["bash", "-c", definitions + '\nverify_existing_scheduler "$1" "$2"',
                               "test", str(self.systemctl), str(self.hook)],
                              env=dict(os.environ, **env), capture_output=True, text=True)

    def test_existing_scheduler_pass_without_mutating_or_claiming_dry_run(self):
        result = self.verify()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("CERT_RENEWAL_TIMER=EXISTING_ACTIVE_ENABLED", result.stdout)
        self.assertIn("CERT_RENEWAL_REPAIR=NOT_REQUIRED", result.stdout)
        self.assertIn("CERTBOT_ACME_DRY_RUN=NOT_RUN_EXISTING_TIMER", result.stdout)
        self.assertNotIn("CERTBOT_ACME_DRY_RUN=PASS", result.stdout)

    def test_other_service_or_unsafe_options_rejected(self):
        for env, failure in [
            ({"FIXTURE_TRIGGER": "other.service"}, "EXISTING_TIMER_TARGET_MISMATCH"),
            ({"FIXTURE_EXEC": "/usr/bin/certbot renew --staging"}, "EXISTING_SERVICE_SCOPE_UNCONFIRMED"),
            ({"FIXTURE_EXEC": "/usr/bin/certbot renew --cert-name another"}, "EXISTING_SERVICE_SCOPE_UNCONFIRMED"),
            ({"FIXTURE_EXEC": "/usr/bin/other renew"}, "EXISTING_SERVICE_NOT_CERTBOT_RENEW"),
            ({"FIXTURE_RESULT": "exit-code"}, "EXISTING_SERVICE_LAST_RESULT_UNCONFIRMED"),
        ]:
            with self.subTest(failure=failure):
                result = self.verify(**env)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(failure, result.stderr)

    def test_hook_with_early_exit_or_missing_is_not_accepted(self):
        self.hook.write_text("#!/bin/sh\nexit 0\nsystemctl reload nginx\n")
        result = self.verify()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("EXISTING_NGINX_RELOAD_HOOK_UNCONFIRMED", result.stderr)
        self.hook.unlink()
        result = self.verify()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("EXISTING_NGINX_RELOAD_HOOK_MISSING", result.stderr)

    def test_health_probe_includes_actual_legacy_scheduler(self):
        source = (ROOT / ".github/workflows/vps-health-probe.yml").read_text()
        self.assertIn("CERTBOT_EXISTING_TIMER=$(systemctl is-active certbot-renew.timer", source)
        self.assertIn("CERTBOT_EXISTING_TIMER_ENABLED=$(systemctl is-enabled certbot-renew.timer", source)
