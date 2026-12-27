"""Safety tests for a read-only certificate scheduler inventory."""
import importlib.util
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[2]
AUDIT = ROOT / "deploy/audit-ip-renewal.py"
WORKFLOW = ROOT / ".github/workflows/vps-cert-renewal-audit.yml"
spec = importlib.util.spec_from_file_location("certificate_scheduler_audit", AUDIT)
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


class CertificateSchedulerAuditTests(unittest.TestCase):
    def test_custom_active_and_enabled_timer_names(self):
        output = "custom-acme-renew.timer loaded active waiting\ncertbot.timer enabled\napt-daily.timer loaded active waiting\n"
        self.assertEqual(audit.timer_names(output), {"custom-acme-renew.timer", "certbot.timer"})

    def test_trigger_service_names_validated(self):
        self.assertEqual(audit.service_names("certbot.service invalid.timer other-acme.service"),
                         ["certbot.service", "other-acme.service"])

    def test_direct_certbot_ip_renewal_scope(self):
        result = audit.summarize_execstart("argv[]=/usr/bin/certbot renew --cert-name 109.122.43.73 --deploy-hook reload-nginx.sh --no-directory-hooks")
        self.assertEqual(result["certificate_scope"], "PRODUCTION_IP")
        self.assertTrue(result["nginx_reload_mentioned"])
        self.assertTrue(result["directory_hooks_disabled"])

    def test_other_or_general_renewal_scope(self):
        self.assertEqual(audit.summarize_execstart("/usr/bin/certbot renew")["certificate_scope"], "ALL_OR_UNSPECIFIED")
        self.assertEqual(audit.summarize_execstart("/usr/bin/certbot renew --cert-name=other")["certificate_scope"], "OTHER_OR_MULTIPLE")
        self.assertEqual(audit.summarize_execstart("/usr/local/bin/other")["certificate_scope"], "NOT_DIRECT_CERTBOT_RENEW")

    def test_diagnostics_never_return_raw_secret_or_execstart(self):
        result = audit.summarize_execstart("/usr/bin/certbot renew --secret fixture-private-value")
        self.assertNotIn("fixture-private-value", str(result))

    def test_workflow_only_connects_on_main_and_is_read_only(self):
        source = WORKFLOW.read_text()
        self.assertIn("github.ref == 'refs/heads/main'", source)
        self.assertIn("StrictHostKeyChecking=yes", source)
        self.assertIn("verify-renewal-historical-host-key.sh --scan", source)
        self.assertIn("'python3 -' < deploy/audit-ip-renewal.py", source)
        for token in ["systemctl restart", "systemctl enable", "systemctl disable", "certbot renew --", "--apply"]:
            self.assertNotIn(token, source)
        program = AUDIT.read_text()
        self.assertNotIn("shell=True", program)
        self.assertNotIn("write_text(", program)

    def test_reload_hook_exactly_one_safe_action(self):
        self.assertTrue(audit.reload_hook_confirmed("#!/bin/sh\nsystemctl reload nginx\n"))
        self.assertTrue(audit.reload_hook_confirmed("#!/bin/sh\n/usr/sbin/nginx -t && /usr/bin/systemctl reload nginx.service\n"))
        self.assertFalse(audit.reload_hook_confirmed("#!/bin/sh\nexit 0\nsystemctl reload nginx\n"))
        self.assertFalse(audit.reload_hook_confirmed("# systemctl reload nginx\n"))

    def test_existing_scheduler_verified_only_with_complete_evidence(self):
        timers = {"certbot-renew.timer"}
        timer = {"ActiveState": "active", "UnitFileState": "enabled",
                 "Triggers": "certbot-renew.service", "NextElapseUSecRealtime": "future"}
        service = {"LoadState": "loaded", "Result": "success", "ExecMainStatus": "0",
                   **audit.summarize_execstart("/usr/local/bin/certbot renew --quiet")}
        lineage = dict(present=True, webroot=True, production_acme=True, shortlived_profile=True)
        self.assertTrue(audit.existing_scheduler_verified(timers, timers, timer, service, lineage, True))
        self.assertFalse(audit.existing_scheduler_verified(timers | {"other-acme.timer"}, timers, timer, service, lineage, True))
        self.assertFalse(audit.existing_scheduler_verified(timers, timers, timer, service, lineage, False))
        self.assertFalse(audit.existing_scheduler_verified(timers, timers, timer, dict(service, nonproduction_or_forced=True), lineage, True))
