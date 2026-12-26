"""Offline tests of the exact workflow shell; no VPS/SSH/broker calls."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = (ROOT / ".github/workflows/vps-deploy.yml").read_text()
HELPERS = textwrap.dedent(
    WORKFLOW.split("# BEGIN EXACT_RELEASE_GUARD\n", 1)[1]
    .split("# END EXACT_RELEASE_GUARD", 1)[0]
)


class ReleaseGuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.marker = self.root / "deployed.sha"
        self.env = {
            **os.environ,
            "PATH": str(self.bin) + os.pathsep + os.environ["PATH"],
        }
        self.git("init", "-q")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "user.name", "CI")
        (self.repo / "code.py").write_text("first\n")
        self.git("add", ".")
        self.git("commit", "-qm", "first")
        self.previous = self.git("rev-parse", "HEAD")
        (self.repo / "code.py").write_text("second\n")
        self.git("commit", "-qam", "second")
        self.expected = self.git("rev-parse", "HEAD")
        self.git("update-ref", "refs/remotes/origin/main", self.expected)
        self.git("checkout", "-q", "--detach", self.previous)
        self.marker.write_text(self.previous + "\n")

    def git(self, *args):
        return subprocess.run(
            ["git", *args], cwd=self.repo, check=True,
            capture_output=True, text=True,
        ).stdout.strip()

    def shell(self, command, **env):
        return subprocess.run(
            ["bash", "-c", "set -Eeuo pipefail\n" + HELPERS + "\n" + command],
            cwd=self.repo, env={**self.env, **env}, capture_output=True, text=True,
        )

    def fake_command(self, name, body):
        path = self.bin / name
        path.write_text("#!/usr/bin/env bash\n" + body + "\n")
        path.chmod(0o755)

    def test_exact_fetched_target_accepts_ancestor_checkout_and_untracked_runtime_files(self):
        (self.repo / "private.db").write_text("preserve")
        r = self.shell(f'verify_approved_target "{self.expected}"')
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)
        self.assertEqual((self.repo / "private.db").read_text(), "preserve")

    def test_new_main_cannot_be_deployed_using_older_approval(self):
        result = self.shell(f'verify_approved_target "{self.previous}"')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("DEPLOY_ABORTED_MAIN_MOVED", result.stderr)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)

    def test_dirty_worktree_rejected_before_mutation(self):
        (self.repo / "code.py").write_text("local changes\n")
        result = self.shell(f'verify_approved_target "{self.expected}"')
        self.assertIn("DEPLOY_ABORTED_DIRTY_OR_DIVERGED_WORKTREE", result.stderr)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.repo / "code.py").read_text(), "local changes\n")

    def test_diverged_checkout_rejected(self):
        (self.repo / "code.py").write_text("diverged\n")
        self.git("commit", "-qam", "diverged")
        diverged = self.git("rev-parse", "HEAD")
        result = self.shell(f'verify_approved_target "{self.expected}"')
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.git("rev-parse", "HEAD"), diverged)

    def test_rollback_marker_must_be_exact_existing_ancestor(self):
        command = f'read_rollback_target "{self.marker}" "{self.expected}"'
        r = self.shell(command)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.strip(), self.previous)
        for invalid in ("", "unknown", "0" * 40):
            with self.subTest(marker=invalid):
                self.marker.write_text(invalid)
                r = self.shell(command)
                self.assertNotEqual(r.returncode, 0)
        self.marker.unlink()
        self.assertNotEqual(self.shell(command).returncode, 0)
        self.marker.symlink_to(self.repo / "code.py")
        self.assertNotEqual(self.shell(command).returncode, 0)

    def test_orders_off_requires_boolean_false_at_both_levels(self):
        self.fake_command("curl", """
case "${@: -1}" in
  */iv-skew-flip/status) printf "%s" "$STATUS_JSON" ;;
  */common-feed-health) printf "%s" "$COMMON_JSON" ;;
  *) exit 22 ;;
esac
""")
        for payload, success in [
            ({"status": "ok", "orders_enabled": False, "runtime": {"orders_enabled": False}}, True),
            ({"status": "ok", "orders_enabled": True, "runtime": {"orders_enabled": False}}, False),
            ({"status": "ok", "orders_enabled": False, "runtime": {"orders_enabled": True}}, False),
            ({"status": "ok", "orders_enabled": 0, "runtime": {"orders_enabled": False}}, False),
            ({"status": "ok", "orders_enabled": False, "runtime": {}}, False),
            ({"status": "failed", "orders_enabled": False, "runtime": {"orders_enabled": False}}, False),
            ([], False),
        ]:
            with self.subTest(payload=payload):
                encoded = json.dumps(payload)
                r = self.shell("verify_orders_off", STATUS_JSON=encoded, COMMON_JSON=json.dumps({"status": "success", "owner": "SharedIndexMarketDataRunner", "live_orders": "OFF"}))
                self.assertEqual(r.returncode == 0, success)
                self.assertNotIn(encoded, r.stdout + r.stderr)
        self.assertNotEqual(self.shell("verify_orders_off", STATUS_JSON="not json").returncode, 0)
        self.fake_command("curl", 'exit 22')
        self.assertNotEqual(self.shell("verify_orders_off").returncode, 0)

    def test_closed_cold_runtime_requires_independent_common_feed_off(self):
        self.fake_command("curl", """
case "${@: -1}" in
  */iv-skew-flip/status) printf "%s" "$STATUS_JSON" ;;
  */common-feed-health) printf "%s" "$COMMON_JSON" ;;
  *) exit 22 ;;
esac
""")
        cold = {"status": "ok", "orders_enabled": False, "runtime": None,
                "market_open": False, "runner_status": "STARTING_SHARED_RUNNER",
                "runner_health": {"status": "STARTING_SHARED_RUNNER", "worker_alive": False, "degraded": False}}
        common = {"status": "success", "owner": "SharedIndexMarketDataRunner", "live_orders": "OFF"}
        for payload, corroboration, success in [
            (cold, common, True),
            ({**cold, "market_open": True}, common, False),
            ({**cold, "market_open": 0}, common, False),
            ({**cold, "orders_enabled": True}, common, False),
            ({**cold, "orders_enabled": 0}, common, False),
            ({**cold, "runner_status": "UNKNOWN"}, common, False),
            ({**cold, "runner_status": "SHARED_RUNNER_ERROR",
              "runner_health": {"status": "SHARED_RUNNER_ERROR", "worker_alive": False, "degraded": True}}, common, False),
            ({**cold, "runner_health": {"status": "STARTING_SHARED_RUNNER", "worker_alive": False, "degraded": True}}, common, False),
            ({**cold, "runner_health": {"status": "STARTING_SHARED_RUNNER", "worker_alive": False}}, common, False),
            ({**cold, "runner_health": {"status": "STARTING_SHARED_RUNNER", "worker_alive": True}}, common, False),
            ({**cold, "runner_health": {"status": "STARTING_SHARED_RUNNER", "worker_alive": 0}}, common, False),
            ({**cold, "runtime": {"orders_enabled": True}}, common, False),
            ({**cold, "runtime": {}}, common, False),
            ({key: value for key, value in cold.items() if key != "runtime"}, common, False),
            (cold, {**common, "live_orders": "ON"}, False),
            (cold, {**common, "owner": "UNKNOWN"}, False),
            (cold, {**common, "status": "error"}, False),
            (cold, {}, False),
        ]:
            with self.subTest(payload=payload, corroboration=corroboration):
                r = self.shell("verify_orders_off", STATUS_JSON=json.dumps(payload),
                               COMMON_JSON=json.dumps(corroboration))
                self.assertEqual(r.returncode == 0, success, r.stdout + r.stderr)
                self.assertNotIn(json.dumps(payload), r.stdout + r.stderr)
                if success:
                    self.assertIn("mode=CLOSED_RUNTIME_ABSENT", r.stdout)
        r = self.shell("verify_orders_off", STATUS_JSON=json.dumps(cold), COMMON_JSON="invalid")
        self.assertNotEqual(r.returncode, 0)

    def test_active_runtime_requires_independent_common_feed_off(self):
        self.fake_command("curl", """
case "${@: -1}" in
  */iv-skew-flip/status) printf "%s" "$STATUS_JSON" ;;
  */common-feed-health) printf "%s" "$COMMON_JSON" ;;
  *) exit 22 ;;
esac
""")
        active = {"status": "ok", "orders_enabled": False,
                  "runtime": {"orders_enabled": False}}
        common = {"status": "success", "owner": "SharedIndexMarketDataRunner",
                  "live_orders": "OFF"}
        for payload, corroboration, success in [
            (active, common, True),
            (active, {**common, "live_orders": "ON"}, False),
            (active, {**common, "owner": "OTHER"}, False),
            (active, {**common, "status": "error"}, False),
            ({**active, "orders_enabled": True}, common, False),
            ({**active, "runtime": {"orders_enabled": True}}, common, False),
            (active, {}, False),
        ]:
            with self.subTest(payload=payload, corroboration=corroboration):
                r = self.shell("verify_orders_off", STATUS_JSON=json.dumps(payload),
                               COMMON_JSON=json.dumps(corroboration))
                self.assertEqual(r.returncode == 0, success, r.stdout + r.stderr)
                if success:
                    self.assertIn("mode=ACTIVE_RUNTIME", r.stdout)
        r = self.shell("verify_orders_off", STATUS_JSON=json.dumps(active),
                       COMMON_JSON="invalid")
        self.assertNotEqual(r.returncode, 0)

    def test_service_identity_requires_active_positive_pid_and_start(self):
        self.fake_command("systemctl", 'printf "%s\\n" "$SERVICE_STATE"')
        for value, result in [
            ("ActiveState=active\nMainPID=123\nExecMainStartTimestampMonotonic=1000", "123 1000"),
            ("ActiveState=inactive\nMainPID=123\nExecMainStartTimestampMonotonic=1000", None),
            ("ActiveState=active\nMainPID=0\nExecMainStartTimestampMonotonic=1000", None),
            ("ActiveState=active\nMainPID=123\nExecMainStartTimestampMonotonic=0", None),
        ]:
            with self.subTest(value=value):
                r = self.shell("read_service_identity", SERVICE_STATE=value)
                self.assertEqual(r.returncode == 0, result is not None)
                if result is not None:
                    self.assertEqual(r.stdout.strip(), result)

    def test_marker_never_advances_on_unchanged_or_older_service_start(self):
        self.git("merge", "--ff-only", self.expected)
        for after in ("123 1000", "124 999", "nonsense"):
            with self.subTest(after=after):
                r = self.shell(f'publish_runtime_marker "{self.marker}" "{self.expected}" "123 1000" "{after}"')
                self.assertNotEqual(r.returncode, 0)
                self.assertEqual(self.marker.read_text(), self.previous + "\n")

    def test_marker_never_advances_for_mismatched_or_dirty_checkout(self):
        command = f'publish_runtime_marker "{self.marker}" "{self.expected}" "123 1000" "124 2000"'
        self.assertNotEqual(self.shell(command).returncode, 0)
        self.assertEqual(self.marker.read_text(), self.previous + "\n")
        self.git("merge", "--ff-only", self.expected)
        (self.repo / "code.py").write_text("unverified local code\n")
        self.assertNotEqual(self.shell(command).returncode, 0)
        self.assertEqual(self.marker.read_text(), self.previous + "\n")

    def test_marker_after_new_runtime_publishes_exact_sha(self):
        self.git("merge", "--ff-only", self.expected)
        r = self.shell(f'publish_runtime_marker "{self.marker}" "{self.expected}" "123 1000" "124 2000"')
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.marker.read_text(), self.expected + "\n")
        self.assertIn("RUNTIME_DEPLOYED_SHA=" + self.expected, r.stdout)
        self.assertEqual(list(self.root.glob("deployed.sha.tmp.*")), [])

    def test_workflow_fences_before_network_checkout_and_marker(self):
        dispatch = WORKFLOW.index("DEPLOY_ABORTED_APPROVAL_SHA_OR_REF_MISMATCH")
        ssh = WORKFLOW.index("ssh-keygen")
        self.assertLess(dispatch, ssh)
        fetch = WORKFLOW.index("git_fetch_with_retry || exit 1")
        preflight = WORKFLOW.index('verify_approved_target "$EXPECTED_SHA" || exit 1')
        pre_orders = WORKFLOW.index("verify_orders_off || exit 1", preflight)
        defer = WORKFLOW.index("DEPLOY_DEFERRED_MARKET_HOURS=IST_")
        merge = WORKFLOW.index('git merge --ff-only "$EXPECTED_SHA"')
        self.assertLess(fetch, preflight)
        self.assertLess(preflight, pre_orders)
        self.assertLess(pre_orders, defer)
        self.assertLess(defer, merge)
        live_health = WORKFLOW.index("VPS_LIVE_DATA_HEALTH_GATE_FAILED")
        post_orders = WORKFLOW.index("verify_orders_off || exit 1", live_health)
        publish = WORKFLOW.index('publish_runtime_marker "$DEPLOYED_SHA_FILE"')
        self.assertLess(live_health, post_orders)
        self.assertLess(post_orders, publish)
        self.assertIn('if [[ "$RUNTIME_RESTARTED" == "true" ]]; then', WORKFLOW[live_health:publish])
        self.assertNotIn('git merge --ff-only origin/main', WORKFLOW)
        self.assertNotIn('e6753af8bc9d9ff3684896780758bb069d99f1f9', WORKFLOW)
        self.assertIn("'$APPROVED_SHA'", WORKFLOW)

    def test_market_hours_deferral_leaves_checkout_marker_and_runtime_untouched(self):
        start = WORKFLOW.index('          verify_approved_target "$EXPECTED_SHA" || exit 1')
        stop = WORKFLOW.index('          if ! git merge --ff-only "$EXPECTED_SHA"', start)
        preflight = textwrap.dedent(WORKFLOW[start:stop])
        self.fake_command("curl", """
case "${@: -1}" in
  */iv-skew-flip/status) printf "%s" "$STATUS_JSON" ;;
  */common-feed-health) printf "%s" "$COMMON_JSON" ;;
  *) exit 22 ;;
esac
""")
        self.fake_command("systemctl", "printf 'ActiveState=active\\nMainPID=123\\nExecMainStartTimestampMonotonic=1000\\n'")
        self.fake_command("date", 'case "$1" in +%H%M) echo 1200;; +%u) echo 2;; *) exit 1;; esac')
        env = dict(EXPECTED_SHA=self.expected, DEPLOYED_SHA_FILE=str(self.marker),
                   STATUS_JSON=json.dumps({"status": "ok", "orders_enabled": False,
                                           "runtime": {"orders_enabled": False}}),
                    COMMON_JSON=json.dumps({"status": "success", "owner": "SharedIndexMarketDataRunner", "live_orders": "OFF"}))
        command = preflight + '\nprintf "REACHED_CHECKOUT\\n"'
        r = self.shell(command, FORCE_RESTART="false", **env)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("DEPLOY_DEFERRED_MARKET_HOURS", r.stdout)
        self.assertNotIn("REACHED_CHECKOUT", r.stdout)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)
        self.assertEqual(self.marker.read_text(), self.previous + "\n")
        r = self.shell(command, FORCE_RESTART="true", **env)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("REACHED_CHECKOUT", r.stdout)

    def test_no_restart_never_publishes_new_marker(self):
        start = WORKFLOW.index('if [[ "$RUNTIME_RESTARTED" == "true" ]]; then')
        stop = WORKFLOW.index('; printf "\\n"; printf "COMMON_FEED_HEALTH', start)
        publication = WORKFLOW[start:stop]
        self.git("merge", "--ff-only", self.expected)
        r = self.shell(publication, RUNTIME_RESTARTED="false",
                       TARGET_DEPLOY_COMMIT=self.expected,
                       PREVIOUS_DEPLOYED_SHA=self.previous,
                       DEPLOYED_SHA_FILE=str(self.marker), EXPECTED_SHA=self.expected)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("RUNTIME_DEPLOY_PENDING_SHA=" + self.expected, r.stdout)
        self.assertEqual(self.marker.read_text(), self.previous + "\n")

    def test_dispatch_approval_guard_rejects_nonmain_or_different_sha(self):
        start = WORKFLOW.index('          if [[ "$GITHUB_REF"')
        stop = WORKFLOW.index("          printf '%s' \"$VPS_KEY_B64\"", start)
        guard = textwrap.dedent(WORKFLOW[start:stop])
        for ref, approved, workflow_sha, success in [
            ("refs/heads/main", self.expected, self.expected, True),
            ("refs/heads/main", self.previous, self.expected, False),
            ("refs/heads/pr-branch", self.expected, self.expected, False),
            ("refs/heads/main", "malformed", self.expected, False),
        ]:
            r = self.shell(guard, GITHUB_REF=ref, APPROVED_SHA=approved, GITHUB_SHA=workflow_sha)
            self.assertEqual(r.returncode == 0, success)

    def test_remote_script_syntax_and_yaml_contract(self):
        m = re.search(r"cat > /tmp/vps_remote_deploy.sh <<'REMOTE_SCRIPT'\n(.*?)\n\s+REMOTE_SCRIPT\n", WORKFLOW, re.DOTALL)
        self.assertIsNotNone(m)
        script = re.sub(r"\$\{\{.*?\}\}", "1", textwrap.dedent(m.group(1)))
        r = subprocess.run(["bash", "-n"], input=script, text=True, capture_output=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("expected_sha:", WORKFLOW)
        self.assertIn("${{ inputs.expected_sha }}", WORKFLOW)


if __name__ == "__main__":
    unittest.main()
