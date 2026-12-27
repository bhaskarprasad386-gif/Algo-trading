"""No live SSH: validate the migration pin preparation with local keys."""
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[2]


class MigrationPinTests(unittest.TestCase):
    def test_runner_pin_requires_exact_host_before_ssh(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            key = root / "fixture"
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True)
            public = key.with_suffix(".pub").read_text().split()[:2]
            for name in ("vps-deploy.yml", "vps-frontend-deploy.yml"):
                workflow = (ROOT / ".github/workflows" / name).read_text()
                start = workflow.index('          : "${VPS_KNOWN_HOSTS:?Verified host key required}"')
                end = workflow.index("          SSH_OPTS=", start)
                snippet = textwrap.dedent(workflow[start:end])
                snippet = snippet.replace("/tmp/vps_known_hosts", str(root / "known_hosts"))
                for known_hosts, expected in (
                    ("", False),
                    ("old.example " + " ".join(public), False),
                    ("new.example " + " ".join(public), True),
                ):
                    with self.subTest(workflow=name, expected=expected):
                        env = dict(os.environ, VPS_KNOWN_HOSTS=known_hosts, VPS_HOST="new.example",
                                   SSH_KNOWN_HOSTS=str(root / "known_hosts"))
                        proc = subprocess.run(["bash", "-e", "-u", "-c", snippet],
                                              env=env, capture_output=True, text=True)
                        self.assertEqual(proc.returncode == 0, expected)
                self.assertNotIn("ssh-keyscan", workflow)
                self.assertIn("StrictHostKeyChecking=yes", workflow)
                self.assertIn("GlobalKnownHostsFile=/dev/null", workflow)
                self.assertIn("UpdateHostKeys=no", workflow)

    def test_health_probe_workflow_not_oversized(self):
        workflow = (ROOT / ".github/workflows/vps-health-probe.yml").read_text()
        script = (ROOT / "deploy/vps-health-probe.sh").read_text()
        self.assertLess(len(workflow.encode()), 18000)
        self.assertIn("run: bash deploy/vps-health-probe.sh", workflow)
        self.assertNotIn("ssh-keyscan", script)
        self.assertIn("SSH_PINNED_HOST_KEY_READY", script)
        subprocess.run(["bash", "-n"], input=script, text=True, check=True)
