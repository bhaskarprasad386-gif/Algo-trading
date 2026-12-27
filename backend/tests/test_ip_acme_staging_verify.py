"""Offline controls for the one-time production staging-only verification."""
import importlib.util
from datetime import datetime
from pathlib import Path
import subprocess
from contextlib import ExitStack
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("staging_verify", ROOT / "deploy/verify-ip-acme-staging.py")
verify = importlib.util.module_from_spec(spec)
spec.loader.exec_module(verify)


class ACMEStagingVerificationTests(unittest.TestCase):
    def test_staging_command_only_existing_ip_no_real_renew_or_hooks(self):
        args = verify.certbot_command("/usr/local/bin/certbot")
        self.assertEqual(args[1], "renew")
        self.assertIn("--dry-run", args)
        self.assertEqual(args[args.index("--cert-name") + 1], "109.122.43.73")
        self.assertEqual(args[args.index("--server") + 1], verify.STAGING)
        self.assertIn("--no-directory-hooks", args)
        for hook in ("--pre-hook", "--post-hook", "--deploy-hook"):
            self.assertEqual(args[args.index(hook) + 1], "/bin/true")
        for option in ("--force-renewal", "--run-deploy-hooks", "--break-my-certs", "--no-verify-ssl"):
            self.assertNotIn(option, args)

    def test_market_guard_includes_near_open(self):
        for h, m, allowed in ((0, 35, True), (9, 7, True), (9, 10, False),
                               (9, 15, False), (15, 44, False), (15, 45, True)):
            self.assertEqual(verify.allowed_window(datetime(2026, 12, 7, h, m, tzinfo=verify.IST)), allowed)

    def test_timer_parse_with_explicit_timezone(self):
        now = datetime(2026, 12, 7, 0, 35, tzinfo=verify.IST)
        self.assertEqual(verify.next_trigger_seconds("Mon 2026-12-07 00:45:00 IST", now), 600)
        self.assertEqual(verify.next_trigger_seconds("Sun 2026-12-06 19:15:00 UTC", now), 600)
        with self.assertRaises(verify.VerificationError):
            verify.next_trigger_seconds("n/a", now)

    def test_idle_scheduler_and_next_trigger_guard(self):
        now = datetime(2026, 12, 7, 0, 35, tzinfo=verify.IST)
        metadata = {
            (verify.TIMER, "ActiveState"): "active", (verify.TIMER, "UnitFileState"): "enabled",
            (verify.TIMER, "Triggers"): verify.SERVICE,
            (verify.SERVICE, "ActiveState"): "inactive", (verify.SERVICE, "Result"): "success",
            (verify.TIMER, "NextElapseUSecRealtime"): "Mon 2026-12-07 12:18:37 IST",
        }
        with patch.object(verify, "property_value", side_effect=lambda unit, prop: metadata[unit, prop]):
            verify.assert_idle_scheduler(now)
            metadata[verify.SERVICE, "ActiveState"] = "activating"
            with self.assertRaisesRegex(verify.VerificationError, "CURRENTLY_RUNNING"):
                verify.assert_idle_scheduler(now)
            metadata[verify.SERVICE, "ActiveState"] = "inactive"
            metadata[verify.TIMER, "NextElapseUSecRealtime"] = "Mon 2026-12-07 00:38:00 IST"
            with self.assertRaisesRegex(verify.VerificationError, "TOO_CLOSE"):
                verify.assert_idle_scheduler(now)

    def test_lineage_fails_closed_for_unexpected_plugins_or_ca(self):
        valid = "authenticator = webroot\nserver = " + verify.PRODUCTION + "\npreferred_profile = shortlived"
        verify.assert_lineage(valid)
        for altered in (valid.replace("webroot", "standalone"),
                        valid + "\ninstaller = nginx",
                        valid.replace(verify.PRODUCTION, verify.STAGING),
                        valid.replace("shortlived", "classic"),
                        valid + "\npre_hook = systemctl stop nginx",
                        valid + "\nrun_deploy_hooks = true"):
            with self.assertRaises(verify.VerificationError):
                verify.assert_lineage(altered)

    def test_failure_classification_and_no_false_success(self):
        self.assertEqual(verify.classify_failure("another instance is running"), "LOCK_BUSY")
        self.assertEqual(verify.classify_failure("Invalid response from HTTP server"), "HTTP_CHALLENGE_FAILED")
        self.assertFalse(verify.successful_simulation("No renewals were attempted."))
        self.assertTrue(verify.successful_simulation("Congratulations, all simulated renewals succeeded:"))

    def test_staging_failure_still_checks_production_fingerprint_and_services(self):
        valid = "authenticator = webroot\nserver = " + verify.PRODUCTION + "\npreferred_profile = shortlived"
        with ExitStack() as stack:
            stack.enter_context(patch.object(verify.os, "geteuid", return_value=0))
            stack.enter_context(patch.object(verify, "allowed_window", return_value=True))
            stack.enter_context(patch.object(verify, "assert_idle_scheduler"))
            stack.enter_context(patch.object(verify.Path, "is_file", return_value=True))
            stack.enter_context(patch.object(verify.Path, "read_text", return_value=valid))
            stack.enter_context(patch.object(verify.shutil, "which", return_value="/bin/certbot"))
            local = stack.enter_context(patch.object(verify, "local_fingerprint", return_value="fixture"))
            served = stack.enter_context(patch.object(verify, "public_fingerprint", return_value="fixture"))
            processes = stack.enter_context(patch.object(verify, "service_identities", return_value={"nginx": ("42", "1")}))
            invoke = stack.enter_context(patch.object(verify, "command", return_value=subprocess.CompletedProcess([], 1, "", "invalid response")))
            stack.enter_context(patch("builtins.print"))
            with self.assertRaisesRegex(verify.VerificationError, "HTTP_CHALLENGE_FAILED"):
                verify.main()
            self.assertEqual(local.call_count, 2)
            self.assertEqual(served.call_count, 2)
            self.assertEqual(processes.call_count, 2)
            self.assertIn("--dry-run", invoke.call_args.args[0])

    def test_workflow_main_only_and_one_time_marker(self):
        source = (ROOT / ".github/workflows/vps-acme-staging-verify.yml").read_text()
        self.assertIn("github.event_name == 'push' && github.ref == 'refs/heads/main'", source)
        self.assertIn("deploy/acme-staging-verification-request-20261207.txt", source)
        self.assertNotIn("schedule:", source)
        self.assertNotIn("workflow_dispatch:", source)
        self.assertIn("StrictHostKeyChecking=yes", source)
        self.assertIn("verify-renewal-historical-host-key.sh --scan", source)
        self.assertIn("if: always()", source)
