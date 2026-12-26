import os
import re
import subprocess
import textwrap
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def _run(command, *, cwd=None, env=None):
    return subprocess.run(
        command, cwd=cwd, env=env, check=True, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )


def test_rollback_script_has_valid_shell_syntax():
    script = ROOT / "deploy" / "rollback-vps.sh"
    _run(["bash", "-n", str(script)])


def test_vps_deploy_remote_script_has_valid_shell_syntax():
    workflow = (ROOT / ".github" / "workflows" / "vps-deploy.yml").read_text()
    match = re.search(
        r"cat > /tmp/vps_remote_deploy.sh <<'REMOTE_SCRIPT'\n(.*?)\n\s+REMOTE_SCRIPT\n",
        workflow,
        re.DOTALL,
    )
    assert match is not None
    remote = textwrap.dedent(match.group(1))
    remote = re.sub(r"\$\{\{.*?\}\}", "false", remote)
    subprocess.run(
        ["bash", "-n"], input=remote, text=True, check=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    assert "rollback_on_failure" in remote
    assert "deploy/rollback-vps.sh" in remote
    assert remote.count('ROLLBACK_ARMED=true; bash deploy/bootstrap-vps.sh --expected-sha "$EXPECTED_SHA"') == 2


def test_rollback_restores_previous_code_without_deleting_runtime_state(tmp_path):
    app = tmp_path / "app"
    app.mkdir()
    _run(["git", "init", "-q", str(app)])
    _run(["git", "config", "user.email", "ci@example.invalid"], cwd=app)
    _run(["git", "config", "user.name", "CI Test"], cwd=app)

    (app / "backend").mkdir()
    (app / "deploy").mkdir()
    (app / "backend" / "requirements.txt").write_text("# test requirements\n")
    (app / "deploy" / "algo-trading.service").write_text("[Service]\nExecStart=/bin/true\n")
    health_gate_log = tmp_path / "rollback-health.log"
    (app / "deploy" / "vps-health-gate.sh").write_text(
        f"#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> '{health_gate_log}'\n"
    )
    (app / "app-version.txt").write_text("previous\n")
    _run(["git", "add", "."], cwd=app)
    _run(["git", "commit", "-qm", "previous runtime"], cwd=app)
    previous_sha = _run(["git", "rev-parse", "HEAD"], cwd=app).stdout.strip()

    script = ROOT / "deploy" / "rollback-vps.sh"
    (app / "deploy" / "rollback-vps.sh").write_bytes(script.read_bytes())
    (app / "app-version.txt").write_text("failed candidate\n")
    _run(["git", "add", "."], cwd=app)
    _run(["git", "commit", "-qm", "candidate runtime"], cwd=app)

    # These are deliberately untracked runtime files; rollback must not run git clean.
    (app / "backend" / ".env").write_text("BROKER_SECRET=preserve-me\n")
    (app / "backend" / "market-data.sqlite3").write_bytes(b"market-data-state")

    venv = tmp_path / "venv"
    (venv / "bin").mkdir(parents=True)
    pip_log = tmp_path / "pip.log"
    pip = venv / "bin" / "pip"
    pip.write_text(f"#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> '{pip_log}'\n")
    pip.chmod(0o755)

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    systemctl_log = tmp_path / "systemctl.log"
    systemctl = fake_bin / "systemctl"
    systemctl.write_text(
        "#!/usr/bin/env bash\n"
        f"printf '%s\\n' \"$*\" >> '{systemctl_log}'\n"
        "if [[ \"$1\" == \"is-active\" ]]; then printf 'active\\n'; fi\n"
    )
    systemctl.chmod(0o755)

    systemd_dir = tmp_path / "systemd"
    systemd_dir.mkdir()
    sender_unit = systemd_dir / "algo-positioning-telegram.service"
    sender_unit.write_text("[Service]\nExecStart=/bin/true\n")
    sender_state = tmp_path / "positioning-outbox.sqlite3"
    sender_state.write_bytes(b"delivery-state")
    deployed_sha_file = tmp_path / "runtime-deployed.sha"
    env = os.environ.copy()
    env.update({
        "PATH": f"{fake_bin}:{os.environ.get('PATH', '')}",
        "ALGO_TRADING_APP_DIR": str(app),
        "ALGO_TRADING_VENV_DIR": str(venv),
        "ALGO_TRADING_SYSTEMD_DIR": str(systemd_dir),
        "ALGO_TRADING_DEPLOYED_SHA_FILE": str(deployed_sha_file),
    })

    result = _run(["bash", str(app / "deploy" / "rollback-vps.sh"), previous_sha], env=env)
    assert "ROLLBACK_SUCCESS" in result.stdout
    assert "ROLLBACK_HEALTH 24 8 10" in health_gate_log.read_text()
    assert "ROLLBACK_LIVE_DATA_HEALTH 12 8 2" in health_gate_log.read_text()
    assert _run(["git", "rev-parse", "HEAD"], cwd=app).stdout.strip() == previous_sha
    assert (app / "app-version.txt").read_text() == "previous\n"
    assert (app / "backend" / ".env").read_text() == "BROKER_SECRET=preserve-me\n"
    assert (app / "backend" / "market-data.sqlite3").read_bytes() == b"market-data-state"
    assert deployed_sha_file.read_text().strip() == previous_sha
    assert (systemd_dir / "algo-trading.service").is_file()
    assert "install --no-cache-dir" in pip_log.read_text()
    assert "daemon-reload" in systemctl_log.read_text()
    assert "restart algo-trading.service" in systemctl_log.read_text()
    assert "stop algo-positioning-telegram.service" in systemctl_log.read_text()
    assert "disable --now algo-positioning-telegram.service" in systemctl_log.read_text()
    assert not sender_unit.exists()
    assert sender_state.read_bytes() == b"delivery-state"
