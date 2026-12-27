"""Offline tests of the exact workflow shell; no VPS/SSH/broker calls."""
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = (ROOT / ".github/workflows/vps-deploy.yml").read_text()
REMOTE = (ROOT / "deploy/vps-remote-deploy.sh").read_text()
HELPERS = textwrap.dedent(
    REMOTE.split("# BEGIN EXACT_RELEASE_GUARD\n", 1)[1]
    .split("# END EXACT_RELEASE_GUARD", 1)[0]
)

BOOTSTRAP = (ROOT / "deploy/bootstrap-vps.sh").read_text()
BOOTSTRAP_GATE = BOOTSTRAP.split("# BEGIN BOOTSTRAP_RELEASE_GATE\n", 1)[1].split(
    "# END BOOTSTRAP_RELEASE_GATE", 1
)[0]
FETCH_HELPER = textwrap.dedent(
    REMOTE.split("# BEGIN GIT_FETCH_RETRY_HELPER\n", 1)[1]
    .split("# END GIT_FETCH_RETRY_HELPER", 1)[0]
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

    def bootstrap_gate(self, *args):
        # Run the actual preparation helper in a disposable real Git checkout;
        # no OS provisioning, systemd, network or production state.
        return subprocess.run(
            ["bash", "-c", "set -Eeuo pipefail\n"
             "log() { printf '%s\\n' \"$*\"; }\n"
             "die() { printf '%s\\n' \"$*\" >&2; exit 1; }\n"
             + BOOTSTRAP_GATE + '\nprepare_checkout "$@"', "bootstrap", *args],
            cwd=self.repo, env=self.env, capture_output=True, text=True,
        )

    def test_verified_bootstrap_never_fetches_or_merges_and_preserves_untracked(self):
        self.git("merge", "--ff-only", self.expected)
        state = self.repo / "private.db"
        state.write_text("preserve")
        commands = self.root / "unexpected-git"
        real_git = shutil.which("git")
        self.fake_command("git", f"""
case "$1" in
  fetch|pull|merge) printf "%s\\n" "$1" >> '{commands}'; exit 99 ;;
  *) exec '{real_git}' "$@" ;;
esac
""")
        r = self.bootstrap_gate("--expected-sha", self.expected)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("BOOTSTRAP_VERIFIED_LOCAL_SHA=" + self.expected, r.stdout)
        self.assertFalse(commands.exists())
        self.assertEqual(self.git("rev-parse", "HEAD"), self.expected)
        self.assertEqual(state.read_text(), "preserve")

    def test_verified_bootstrap_rejects_wrong_checkout_moved_ref_and_dirty_state(self):
        r = self.bootstrap_gate("--expected-sha", self.expected)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("BOOTSTRAP_ABORTED_SHA_MISMATCH", r.stderr)
        self.git("merge", "--ff-only", self.expected)
        self.git("update-ref", "refs/remotes/origin/main", self.previous)
        r = self.bootstrap_gate("--expected-sha", self.expected)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("BOOTSTRAP_ABORTED_SHA_MISMATCH", r.stderr)
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        r = self.bootstrap_gate("--expected-sha", self.expected)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("BOOTSTRAP_ABORTED_FETCHED_REF_UNVERIFIED", r.stderr)
        self.git("update-ref", "refs/remotes/origin/main", self.expected)
        (self.repo / "code.py").write_text("dirty")
        self.assertNotEqual(self.bootstrap_gate("--expected-sha", self.expected).returncode, 0)
        self.git("add", "code.py")
        self.assertNotEqual(self.bootstrap_gate("--expected-sha", self.expected).returncode, 0)
        self.assertEqual((self.repo / "code.py").read_text(), "dirty")

    def test_bootstrap_invalid_arguments_fail_without_fetch(self):
        self.fake_command("git", "exit 98")
        for args in [("--expected-sha",), ("--expected-sha", "abcdef"),
                     ("--bad", self.expected), ("--expected-sha", self.expected, "extra")]:
            with self.subTest(args=args):
                r = self.bootstrap_gate(*args)
                self.assertNotEqual(r.returncode, 0)
                self.assertIn("BOOTSTRAP_ABORTED_INVALID_APPROVAL", r.stderr)

    def test_standalone_bootstrap_retains_fetch_and_fast_forward(self):
        real_git = shutil.which("git")
        commands = self.root / "fetch"
        self.fake_command("git", f"""
if [[ "$1" == "fetch" ]]; then
  printf "%s\\n" "$*" >> '{commands}'
  exit 0
fi
exec '{real_git}' "$@"
""")
        r = self.bootstrap_gate()
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(commands.read_text().strip(), "fetch origin main")
        self.assertEqual(self.git("rev-parse", "HEAD"), self.expected)

    def test_bootstrap_gate_precedes_mutation_and_all_workflow_calls_are_pinned(self):
        pos = BOOTSTRAP.index('prepare_checkout "$@"')
        for action in ("systemctl disable --now", "rm -f /etc/", "apt_with_lock_retry apt-get",
                       "systemctl restart"):
            self.assertLess(pos, BOOTSTRAP.index(action))
        self.assertEqual(REMOTE.count('bash deploy/bootstrap-vps.sh --expected-sha "$EXPECTED_SHA"'), 2)
        self.assertEqual(REMOTE.count("git fetch origin main"), 1)
        self.assertNotIn("bash deploy/bootstrap-vps.sh;", REMOTE)

    def test_initial_fetch_retries_dns_then_succeeds_or_exhausts_without_checkout(self):
        count_file = self.root / "attempts"
        self.fake_command("sleep", "exit 0")
        self.fake_command("timeout", f"""
printf 'attempt\\n' >> '{count_file}'
count="$(wc -l < '{count_file}')"
if [[ "$RP_MODE" == "recover" && "$count" == 2 ]]; then exit 0; fi
if [[ "$RP_MODE" == "auth" ]]; then echo 'Authentication failed' >&2; exit 128; fi
echo 'fatal: Could not resolve host: github.com' >&2
exit 128
""")
        for mode, expected_attempts, success in [("recover", 2, True), ("dns", 3, False), ("auth", 1, False)]:
            with self.subTest(mode=mode):
                count_file.unlink(missing_ok=True)
                r = self.shell(FETCH_HELPER + "\ngit_fetch_with_retry || exit 1\nprintf 'REACHED_CHECKOUT\\n'",
                               RP_MODE=mode)
                self.assertEqual(r.returncode == 0, success, r.stderr)
                self.assertEqual(len(count_file.read_text().splitlines()), expected_attempts)
                self.assertEqual("REACHED_CHECKOUT" in r.stdout, success)
                self.assertIn("reason=non_retryable" if mode == "auth" else "reason=transient_dns", r.stderr)
                self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)
                self.assertEqual(self.marker.read_text(), self.previous + "\n")
        self.assertIn("DEPLOY_ABORTED_GIT_FETCH_FAILED", self.shell(
            FETCH_HELPER + "\ngit_fetch_with_retry", RP_MODE="dns").stderr)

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

    def test_closed_disconnected_runtime_requires_three_consistent_fresh_observations(self):
        self.fake_command("curl", """
case "${@: -1}" in
  */iv-skew-flip/status) printf "%s" "$STATUS_JSON" ;;
  */common-feed-health) printf "%s" "$COMMON_JSON" ;;
  */live-health) printf "%s" "$LIVE_JSON" ;;
  *) exit 22 ;;
esac
""")
        # Exact lifecycle branch of iv_skew_flip_status when the market is
        # closed, broker login fails and the IV worker cannot be created.
        # The three disconnected groups and failed-connect count reproduce
        # the live-health evidence of failed VPS Deploy run 52019936223.
        groups = ["3:0", "3:1", "3:2"]
        ws = {"required_socket_groups": groups, "connected_groups": [],
              "disconnected_groups": groups, "connect_failures": 3}
        iv = {"status": "ok", "orders_enabled": False, "runtime": None,
              "market_open": False, "runner_status": "SHARED_RUNNER_DISCONNECTED",
              "runner_health": {"status": "SHARED_RUNNER_DISCONNECTED", "worker_alive": False,
                                "shared_runner_ready": False, "degraded": True},
              "shared_runner_connected": False, "shared_runner_ready": False,
              "shared_runner": {"enabled": True, "last_error": None,
                                "initial_option_bootstrap_done": False,
                                "lifecycle": {"shared_websocket": ws}}}
        common = {"status": "success", "owner": "SharedIndexMarketDataRunner",
                  "live_orders": "OFF", "initialized": True, "feed": deepcopy(ws),
                  "_snapshot_cache": {"stale": False, "age_seconds": 0.001}}
        live = {"status": "success", "market_session": "CLOSED", "feed_status": "CLOSED",
                "live_orders": "OFF", "runtime_feed": {**deepcopy(ws), "initialized": True,
                                                       "status": "CLOSED"},
                "_snapshot_cache": {"stale": False, "age_seconds": 0.0}}

        def verify(payloads):
            return self.shell("verify_orders_off", STATUS_JSON=json.dumps(payloads[0]),
                              COMMON_JSON=json.dumps(payloads[1]), LIVE_JSON=json.dumps(payloads[2]))

        original = [iv, common, live]
        r = verify(original)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("mode=CLOSED_RUNTIME_DISCONNECTED", r.stdout)
        self.assertIn("DEPLOY_FEED_READINESS=DEGRADED_CLOSED_SESSION", r.stdout)

        # Partial outage with matching group evidence also remains distinguishable
        # from an active, fully connected runner. The IV worker is still absent.
        partial = deepcopy(original)
        for feed in (partial[0]["shared_runner"]["lifecycle"]["shared_websocket"],
                     partial[1]["feed"], partial[2]["runtime_feed"]):
            feed["connected_groups"] = ["3:0"]
            feed["disconnected_groups"] = ["3:1", "3:2"]
        self.assertEqual(verify(partial).returncode, 0)

        # Contradictions, unknown startup errors, stale/malformed evidence and
        # non-boolean flags are never a reason to weaken the release fence.
        negative_cases = [
            (0, ("market_open",), True),
            (0, ("market_open",), 0),
            (0, ("orders_enabled",), True),
            (0, ("orders_enabled",), 0),
            (0, ("runner_status",), "SHARED_RUNNER_ERROR"),
            (0, ("runner_health", "status"), "UNKNOWN"),
            (0, ("runner_health", "worker_alive"), True),
            (0, ("runner_health", "worker_alive"), 0),
            (0, ("runner_health", "degraded"), False),
            (0, ("runner_health", "degraded"), 1),
            (0, ("runner_health", "shared_runner_ready"), True),
            (0, ("shared_runner_ready",), True),
            (0, ("shared_runner_connected",), True),
            (0, ("runtime",), {"orders_enabled": True}),
            (0, ("shared_runner", "enabled"), False),
            (0, ("shared_runner", "last_error"), "unexpected startup error"),
            (0, ("shared_runner", "initial_option_bootstrap_done"), True),
            (0, ("shared_runner", "lifecycle", "shared_websocket", "required_socket_groups"), []),
            (0, ("shared_runner", "lifecycle", "shared_websocket", "connected_groups"), groups),
            (1, ("owner",), "OTHER"),
            (1, ("live_orders",), "ON"),
            (1, ("status",), "error"),
            (1, ("initialized",), False),
            (1, ("feed", "required_socket_groups"), ["3:0"]),
            (1, ("feed", "disconnected_groups"), ["3:0"]),
            (1, ("feed", "connected_groups"), ["3:0"]),
            (1, ("feed", "connect_failures"), 0),
            (1, ("_snapshot_cache", "stale"), True),
            (1, ("_snapshot_cache", "age_seconds"), 5.01),
            (1, ("_snapshot_cache", "age_seconds"), True),
            (2, ("status",), "error"),
            (2, ("market_session",), "OPEN"),
            (2, ("feed_status",), "STALE"),
            (2, ("live_orders",), "ON"),
            (2, ("runtime_feed", "initialized"), False),
            (2, ("runtime_feed", "status"), "LIVE"),
            (2, ("runtime_feed", "connect_failures"), 0),
            (2, ("runtime_feed", "disconnected_groups"), []),
            (2, ("_snapshot_cache", "stale"), True),
            (2, ("_snapshot_cache", "age_seconds"), float("nan")),
        ]
        for which, path, value in negative_cases:
            changed = deepcopy(original)
            obj = changed[which]
            for key in path[:-1]:
                obj = obj[key]
            obj[path[-1]] = value
            with self.subTest(which=which, path=path, value=value):
                r = verify(changed)
                self.assertNotEqual(r.returncode, 0, r.stdout)
                self.assertIn("DEPLOY_ABORTED_ORDERS_OFF_UNVERIFIED", r.stderr)
                self.assertNotIn("ORDERS_OFF_VERIFIED=true", r.stdout)
                self.assertNotIn("unexpected startup error", r.stderr)
        for which, key in [(0, "runtime"), (0, "shared_runner"), (1, "feed"),
                           (1, "_snapshot_cache"), (2, "runtime_feed"), (2, "_snapshot_cache")]:
            changed = deepcopy(original)
            del changed[which][key]
            self.assertNotEqual(verify(changed).returncode, 0)
        r = self.shell("verify_orders_off", STATUS_JSON=json.dumps(iv),
                       COMMON_JSON=json.dumps(common), LIVE_JSON="not json")
        self.assertNotEqual(r.returncode, 0)
        self.assertNotIn("ORDERS_OFF_VERIFIED=true", r.stdout)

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
        fetch = REMOTE.index("git_fetch_with_retry || exit 1")
        preflight = REMOTE.index('verify_approved_target "$EXPECTED_SHA" || exit 1')
        pre_orders = REMOTE.index("verify_orders_off || exit 1", preflight)
        defer = REMOTE.index("DEPLOY_DEFERRED_MARKET_HOURS=IST_")
        merge = REMOTE.index('git merge --ff-only "$EXPECTED_SHA"')
        self.assertLess(fetch, preflight)
        self.assertLess(preflight, pre_orders)
        self.assertLess(pre_orders, defer)
        self.assertLess(defer, merge)
        live_health = REMOTE.index("VPS_LIVE_DATA_HEALTH_GATE_FAILED")
        post_orders = REMOTE.index("verify_orders_off || exit 1", live_health)
        publish = REMOTE.index('publish_runtime_marker "$DEPLOYED_SHA_FILE"')
        self.assertLess(live_health, post_orders)
        self.assertLess(post_orders, publish)
        self.assertIn('if [[ "$RUNTIME_RESTARTED" == "true" ]]; then', REMOTE[live_health:publish])
        self.assertNotIn('git merge --ff-only origin/main', REMOTE)
        self.assertNotIn('e6753af8bc9d9ff3684896780758bb069d99f1f9', REMOTE)
        self.assertIn("'$APPROVED_SHA'", WORKFLOW)

    def test_market_hours_deferral_leaves_checkout_marker_and_runtime_untouched(self):
        start = REMOTE.index('verify_approved_target "$EXPECTED_SHA" || exit 1')
        stop = REMOTE.index('if ! git merge --ff-only "$EXPECTED_SHA"', start)
        preflight = textwrap.dedent(REMOTE[start:stop])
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
        start = REMOTE.index('if [[ "$RUNTIME_RESTARTED" == "true" ]]; then')
        stop = REMOTE.index('; printf "\\n"; printf "COMMON_FEED_HEALTH', start)
        publication = REMOTE[start:stop]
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
        stop = WORKFLOW.index("          # Pin the streamed script", start)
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
        result = subprocess.run(["bash", "-n"], input=REMOTE, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("expected_sha:", WORKFLOW)
        self.assertIn("${{ inputs.expected_sha }}", WORKFLOW)
        self.assertNotIn("${{", REMOTE)
        self.assertIn("ref: ${{ github.sha }}", WORKFLOW)
        self.assertIn("persist-credentials: false", WORKFLOW)
        self.assertIn("github.event_name == 'workflow_dispatch'", WORKFLOW)
        self.assertIn(" < deploy/vps-remote-deploy.sh", WORKFLOW)
        self.assertIn("'$GITHUB_RUN_ID'", WORKFLOW)
        self.assertNotIn("<<'REMOTE_SCRIPT'", WORKFLOW)
        self.assertLess(len(WORKFLOW.encode("utf-8")), 18000)

    def test_runner_verifies_checked_out_sha_and_arguments_before_secrets(self):
        start = WORKFLOW.index('          if [[ "$(git rev-parse --verify HEAD)"')
        stop = WORKFLOW.index("          bash -n deploy/vps-remote-deploy.sh", start)
        gate = textwrap.dedent(WORKFLOW[start:stop])
        self.assertLess(start, WORKFLOW.index("          printf '%s' \"$VPS_KEY_B64\""))
        for sha, run_id, force, success in [
            (self.previous, "42", "false", True),
            (self.expected, "42", "false", False),
            (self.previous, "not-a-run", "false", False),
            (self.previous, "42", "invalid", False),
        ]:
            result = self.shell(gate, APPROVED_SHA=sha, GITHUB_RUN_ID=run_id, FORCE_RESTART=force)
            self.assertEqual(result.returncode == 0, success)

    def test_runner_streams_exact_remote_script_after_successful_ssh_preflight(self):
        # Execute the real YAML shell with fake SSH/key commands and only
        # disposable local paths. No sockets, credentials or VPS writes.
        runner = textwrap.dedent(WORKFLOW.split("        run: |\n", 1)[1])
        tmp_dir = self.root / "runner-tmp"
        tmp_dir.mkdir()
        runner = runner.replace("/tmp/vps_", str(tmp_dir / "vps_"))
        remote_file = self.repo / "deploy/vps-remote-deploy.sh"
        remote_file.parent.mkdir()
        remote_file.write_text(REMOTE)
        self.git("add", ".")
        self.git("commit", "-qm", "approved remote script")
        sha = self.git("rev-parse", "HEAD")
        self.fake_command("ssh-keygen", "printf 'fake-key\\n'")
        self.fake_command("ssh-keyscan", "printf 'fake-host-key\\n'")
        self.fake_command("timeout", 'shift; exec "$@"')
        transcript = self.root / "ssh-calls"
        received = self.root / "received-script"
        self.fake_command("ssh", f"""
printf '%s\\n' "${{@: -1}}" >> '{transcript}'
if [[ "${{@: -1}}" == "echo SSH_AUTH_PREFLIGHT_OK" ]]; then
    [[ "$PRECHECK_OK" == yes ]]
else
    cat > '{received}'
fi
""")
        home = self.root / "home"
        home.mkdir()
        env = dict(HOME=str(home), GITHUB_REF="refs/heads/main",
                   APPROVED_SHA=sha, GITHUB_SHA=sha, FORCE_RESTART="false",
                   GITHUB_RUN_ID="123", VPS_KEY_B64="dGVzdA==",
                   VPS_HOST="dummy.invalid", VPS_USER="test")
        failed = self.shell(runner, **env, PRECHECK_OK="no")
        self.assertNotEqual(failed.returncode, 0)
        self.assertFalse(received.exists())
        self.assertEqual(transcript.read_text().splitlines(), ["echo SSH_AUTH_PREFLIGHT_OK"])
        transcript.unlink()
        passed = self.shell(runner, **env, PRECHECK_OK="yes")
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertEqual(received.read_text(), REMOTE)
        self.assertEqual(transcript.read_text().splitlines(),
                         ["echo SSH_AUTH_PREFLIGHT_OK", f"bash -s -- 'false' '{sha}' '123'"])

    def test_remote_invalid_arguments_fail_before_any_vps_mutation(self):
        for force, sha, run_id in [
            ("false", self.previous, ""),
            ("false", self.previous, "../bad"),
            ("false", "invalid", "42"),
            ("invalid", self.previous, "42"),
        ]:
            result = subprocess.run(["bash", "-s", "--", force, sha, run_id], input=REMOTE,
                                    cwd=self.repo, env=self.env, text=True, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("DEPLOY_ABORTED_REMOTE_APPROVAL_INVALID", result.stderr)
            self.assertNotIn("REMOTE_DEPLOY_SCRIPT_STARTED", result.stdout)
            self.assertEqual(self.git("rev-parse", "HEAD"), self.previous)


if __name__ == "__main__":
    unittest.main()
