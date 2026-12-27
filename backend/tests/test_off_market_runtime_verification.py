from app.market_data.common_strategy_feed import CommonStrategyMarketFeed, replay_cached_snapshots
from app.market_data.shared_cache import get_shared_market_data_cache


def test_offmarket_replay_accepts_only_snapshots_inside_freshness_and_future_skew(monkeypatch):
    import app.market_data.common_strategy_feed as feed_module

    now_ns = 1_800_000_000_000_000_000
    monkeypatch.setattr(feed_module, "time_ns", lambda: now_ns)
    cache = get_shared_market_data_cache()
    cache.clear()
    descriptors = [
        CommonStrategyMarketFeed.descriptor(
            exchange="NSE", token="offmarket-fresh", symbol="FRESH-EQ",
            instrument_type="equity", segment="NSE",
        ),
        CommonStrategyMarketFeed.descriptor(
            exchange="NSE", token="offmarket-stale", symbol="STALE-EQ",
            instrument_type="equity", segment="NSE",
        ),
        CommonStrategyMarketFeed.descriptor(
            exchange="NSE", token="offmarket-future", symbol="FUTURE-EQ",
            instrument_type="equity", segment="NSE",
        ),
    ]
    try:
        cache.put(descriptors[0].key.value, {"timestamp_ns": now_ns + 500_000_000, "ltp": 101.0})
        cache.put(descriptors[1].key.value, {"timestamp_ns": now_ns - 6_000_000_000, "ltp": 99.0})
        cache.put(descriptors[2].key.value, {"timestamp_ns": now_ns + 1_500_000_000, "ltp": 102.0})

        received = []
        count = replay_cached_snapshots(descriptors, received.append)

        assert count == 1
        assert len(received) == 1
        assert received[0].symbol == "FRESH-EQ"
        assert received[0].ltp == 101.0
    finally:
        cache.clear()


def test_offmarket_replay_rejects_invalid_freshness_bounds():
    import pytest

    descriptor = CommonStrategyMarketFeed.descriptor(
        exchange="NSE", token="offmarket-invalid-bounds", symbol="INVALID-EQ",
        instrument_type="equity", segment="NSE",
    )
    with pytest.raises(ValueError, match="freshness bounds"):
        replay_cached_snapshots([descriptor], lambda _record: None, max_age_seconds=0)
    with pytest.raises(ValueError, match="freshness bounds"):
        replay_cached_snapshots([descriptor], lambda _record: None, max_future_skew_seconds=-0.1)


def test_offmarket_runtime_workflow_uses_bounded_sqlite_quick_check():
    from pathlib import Path

    workflow = (
        Path(__file__).resolve().parents[2]
        / ".github"
        / "workflows"
        / "offmarket-runtime-verification.yml"
    ).read_text()

    assert 'timeout 15s sqlite3 -batch -noheader backend/algo_trading.db "PRAGMA quick_check(1);"' in workflow
    assert "PRAGMA integrity_check;" not in workflow
    assert "SQLITE_QUICK_CHECK=PASS" in workflow
    assert "SQLITE_QUICK_CHECK_FAILED" in workflow


def test_offmarket_runtime_workflow_does_not_replay_remote_diagnostics():
    from pathlib import Path

    workflow = (
        Path(__file__).resolve().parents[2]
        / ".github"
        / "workflows"
        / "offmarket-runtime-verification.yml"
    ).read_text()

    assert "timeout 150 ssh" in workflow
    assert "'timeout 120s bash -s'" in workflow
    assert "VPS_SSH_ATTEMPT=$attempt FAILED" not in workflow
    assert "remote diagnostics were not replayed" in workflow


def test_offmarket_runtime_workflow_bounds_informational_journal_scan():
    from pathlib import Path

    workflow = (
        Path(__file__).resolve().parents[2]
        / ".github"
        / "workflows"
        / "offmarket-runtime-verification.yml"
    ).read_text()

    assert "timeout 10s journalctl" in workflow
    assert "RECENT_SERVICE_FAULTS=SKIPPED" in workflow



def test_offmarket_vps_verification_is_intentionally_skipped_for_pull_requests():
    from pathlib import Path

    workflow = (
        Path(__file__).resolve().parents[2]
        / ".github"
        / "workflows"
        / "offmarket-runtime-verification.yml"
    ).read_text()

    assert "verify-vps-runtime:" in workflow
    assert "if: github.event_name != 'pull_request'" in workflow
    assert "workflow_dispatch:" in workflow
    assert "schedule:" in workflow


def test_offmarket_vps_verification_is_read_only_and_has_no_deploy_or_restart_steps():
    from pathlib import Path
    import re

    workflow = (
        Path(__file__).resolve().parents[2]
        / ".github"
        / "workflows"
        / "offmarket-runtime-verification.yml"
    ).read_text()

    remote = workflow.split("REMOTE_SCRIPT=$(cat <<'REMOTE'", 1)[1].split("\n          REMOTE", 1)[0]
    mutating_commands = re.compile(
        r"(?im)^\s*(?:systemctl\s+(?:restart|stop|disable|enable)|"
        r"git\s+(?:pull|checkout|reset)|alembic\s+upgrade|"
        r"(?:DROP|DELETE|INSERT|UPDATE)\s+(?:TABLE|FROM|INTO|[A-Z_]+))"
    )
    assert mutating_commands.search(remote) is None

    assert "systemctl is-active algo-trading.service" in remote
    assert "PRAGMA quick_check(1);" in remote
    assert "journalctl" in remote


def test_offmarket_remote_verification_has_one_bounded_ssh_execution():
    from pathlib import Path

    workflow = (
        Path(__file__).resolve().parents[2]
        / ".github"
        / "workflows"
        / "offmarket-runtime-verification.yml"
    ).read_text()

    assert workflow.count("timeout 150 ssh") == 1
    assert "'timeout 120s bash -s'" in workflow
    assert "VPS_SSH_ATTEMPT=" not in workflow


def test_offmarket_current_angel_health_contract_and_error_fencing(tmp_path):
    import copy
    import json
    import subprocess
    import sys
    import textwrap
    from pathlib import Path

    workflow = (
        Path(__file__).resolve().parents[2] / ".github" / "workflows"
        / "offmarket-runtime-verification.yml"
    ).read_text()
    remote = workflow.split("REMOTE_SCRIPT=$(cat <<'REMOTE'", 1)[1].split("\n          REMOTE", 1)[0]
    assert "/api/v1/market-data/shoonya-health" not in remote
    assert "RUNTIME_REVISION_MISMATCH" in remote
    assert "OFFMARKET_HTTP_FAILED=$endpoint" in remote
    assert remote.index('echo "SQLITE_QUICK_CHECK=PASS"') < remote.index('echo "OFFMARKET_RUNTIME_RESULT=PASS"')
    code = textwrap.dedent(remote.split('python3 - "$work" <<\'PY\'\n', 1)[1].split("\n          PY", 1)[0])
    good = {
        "health": {"status": "ok"},
        "live-health": {"market_session": "CLOSED", "live_orders": "OFF", "source": "angelone-live-1s"},
        "common-feed": {
            "status": "success", "initialized": True, "live_orders": "OFF",
            "owner": "SharedIndexMarketDataRunner", "universe": ["NIFTY", "BANKNIFTY"],
            "feed": {"ticks_received": 10, "active_instruments": 52,
                     "socket_groups": 3, "delivery_errors": 0,
                     "required_socket_groups": ["3:0", "3:1", "3:2"],
                     "socket_health_by_group": {},
                     "consumers": ["shared-index-market-data:spot", "shared-index-market-data:futures",
                                   "shared-index-market-data:options"]},
        },
    }

    def verify(values):
        for name, value in values.items():
            (tmp_path / (name + ".json")).write_text(json.dumps(value))
        return subprocess.run([sys.executable, "-c", code, str(tmp_path)], text=True, capture_output=True)

    passed = verify(good)
    assert passed.returncode == 0, passed.stderr
    assert "ANGEL_SHARED_FEED_SCOPE=PASS" in passed.stdout
    for section, field, value in (
        ("live-health", "market_session", "OPEN"),
        ("live-health", "live_orders", "ON"),
        ("live-health", "source", "shoonya-live"),
        ("common-feed", "owner", "OtherRunner"),
        ("common-feed", "universe", ["NIFTY", "MCX"]),
        ("common-feed", "live_orders", "ON"),
    ):
        bad = copy.deepcopy(good)
        bad[section][field] = value
        assert verify(bad).returncode != 0, (section, field)
    for field, value in (("socket_groups", 4), ("active_instruments", 53),
                         ("ticks_received", True), ("consumers", ["other"]),
                         ("required_socket_groups", ["3:0", "3:1", "3:1"])):
        bad = copy.deepcopy(good)
        bad["common-feed"]["feed"][field] = value
        assert verify(bad).returncode != 0, field

def test_cached_snapshot_replay_preserves_provider_provenance(monkeypatch):
    import app.market_data.common_strategy_feed as feed_module

    now_ns = 1_800_000_000_000_000_000
    monkeypatch.setattr(feed_module, "time_ns", lambda: now_ns)
    cache = get_shared_market_data_cache()
    cache.clear()
    descriptor = CommonStrategyMarketFeed.descriptor(
        exchange="NFO", token="provenance-option", symbol="NIFTY-OPTION",
        instrument_type="option", segment="NFO", underlying="NIFTY",
        expiry="2026-12-10", strike=26000.0, option_type="CE",
    )
    snapshot = {
        "timestamp_ns": now_ns,
        "exchange_timestamp_ns": now_ns - 10_000_000,
        "received_at_monotonic_ns": 123_456_789,
        "provider_sequence_number": 987654,
        "provider_session_id": "angelone:process:3:0:42",
        "received_at_wall_ns": now_ns + 1,
        "timeframe": "1s",
        "ltp": 125.5,
        "strike": 26000.0,
        "option_type": "CE",
    }
    try:
        cache.put(descriptor.key.value, snapshot)
        received = []
        assert replay_cached_snapshots([descriptor], received.append) == 1
        record = received[0]
        assert record.exchange_timestamp_ns == now_ns - 10_000_000
        assert record.received_at_monotonic_ns == 123_456_789
        assert record.provider_sequence_number == 987654
        assert record.provider_session_id == "angelone:process:3:0:42"
        assert record.received_at_wall_ns == now_ns + 1
    finally:
        cache.clear()


def test_cached_snapshot_replay_omits_invalid_optional_provenance():
    from app.market_data.common_strategy_feed import _record_from_snapshot

    descriptor = CommonStrategyMarketFeed.descriptor(
        exchange="NFO", token="invalid-provenance-option", symbol="NIFTY-OPTION",
        instrument_type="option", segment="NFO", underlying="NIFTY",
        expiry="2026-12-10", strike=26000.0, option_type="CE",
    )
    record = _record_from_snapshot(descriptor, {
        "timestamp_ns": 1_800_000_000_000_000_000,
        "provider_sequence_number": True,
        "provider_session_id": "   ",
        "received_at_wall_ns": False,
        "strike": 26000.0,
        "option_type": "CE",
    })
    assert record is not None
    assert record.provider_sequence_number is None
    assert record.provider_session_id is None
    assert record.received_at_wall_ns is None




def test_offmarket_keyscan_failure_diagnostics_are_bounded():
    from pathlib import Path

    workflow = Path(__file__).resolve().parents[2] / '.github' / 'workflows' / 'offmarket-runtime-verification.yml'
    source = workflow.read_text(encoding='utf-8')
    block = source.split('Verified host key required', 1)[1].split('REMOTE_SCRIPT=', 1)[0]
    assert 'secrets.VPS_KNOWN_HOSTS' in source
    assert 'ssh-keyscan' not in source
    assert 'ssh-keygen -F "$VPS_HOST"' in block
    assert 'StrictHostKeyChecking yes' in block
    assert 'GlobalKnownHostsFile /dev/null' in block
    assert 'UpdateHostKeys no' in block
    assert 'chmod 600 ~/.ssh/known_hosts' in block
    assert 'exit 1' in block
