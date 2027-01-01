"""Read-only failed-startup evidence; no real VPS or journal access."""
import os
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = (ROOT / "deploy/vps-health-probe.sh").read_text()
HELPER = SCRIPT.split("# BEGIN FAILED_STARTUP_EVIDENCE\n", 1)[1].split(
    "# END FAILED_STARTUP_EVIDENCE", 1
)[0]


class FailedStartupEvidenceTests(unittest.TestCase):
    def run_probe(self, state="failed", invocation="a" * 32, fallback=False):
        fake = r'''
systemctl() {
    case "$*" in
        *ActiveState*) printf "%s\n" "$TEST_STATE" ;;
        *InvocationID*) printf "%s\n" "$TEST_INVOCATION" ;;
        *) return 1 ;;
    esac
}
timeout() {
    [[ "$1" == 5s && "$2" == journalctl && "$*" == *"-n 160" ]] || return 9
    if [[ "$*" == *"_SYSTEMD_INVOCATION_ID="* && "$TEST_FALLBACK" == yes ]]; then
        return 1
    fi
    printf '%s\n' 'Traceback (most recent call last):' \
        '  File "/opt/Algo-Trading/backend/app/main.py", line 413, in lifespan' \
        '    secret = "broker-token-must-never-appear"' \
        'app.market_data.SpoolRecorderError: recorder startup timed out password=secret' \
        'ERROR: Application startup failed. Exiting.'
}
'''
        return subprocess.run(
            ["bash", "-c", "set -eu\n" + fake + HELPER + "\nreport_failed_startup"],
            env={**os.environ, "TEST_STATE": state, "TEST_INVOCATION": invocation,
                 "TEST_FALLBACK": "yes" if fallback else "no"},
            capture_output=True, text=True, check=True,
        )

    def test_failed_invocation_reports_only_allowlisted_traceback(self):
        result = self.run_probe()
        self.assertIn("STARTUP_EVIDENCE_SCOPE=LAST_INVOCATION", result.stdout)
        self.assertIn("STARTUP_FRAME=app/main.py:413:lifespan", result.stdout)
        self.assertIn("STARTUP_EXCEPTION=SpoolRecorderError", result.stdout)
        self.assertIn("STARTUP_SIGNATURE=RECORDER_STARTUP_TIMEOUT", result.stdout)
        self.assertNotIn("secret", result.stdout)

    def test_active_backend_does_not_read_journal(self):
        result = self.run_probe(state="active")
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "")

    def test_missing_invocation_or_failed_lookup_uses_bounded_fallback(self):
        for invocation, fallback in [("", False), ("a" * 32, True)]:
            with self.subTest(invocation=invocation):
                result = self.run_probe(invocation=invocation, fallback=fallback)
                self.assertIn("STARTUP_EVIDENCE_SCOPE=RECENT_UNIT_JOURNAL", result.stdout)
                self.assertIn("STARTUP_SIGNATURE=ASGI_STARTUP_FAILED", result.stdout)
                self.assertNotIn("secret", result.stdout)
