"""Offline safety contracts for the manual-only renewal repair."""
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy/repair-ip-cert-renewal.sh"
WORKFLOW = ROOT / ".github/workflows/vps-cert-renewal-repair.yml"


class CertRenewalRepairTests(unittest.TestCase):
    def test_explicit_main_only_manual_authorization(self):
        source = WORKFLOW.read_text()
        self.assertIn("workflow_dispatch:", source)
        self.assertIn("github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main' && inputs.confirm == 'YES_ENABLE_IP_RENEWAL'", source)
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
        self.assertIn("renew --config /dev/null --cert-name 82.41.67.22", service)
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
