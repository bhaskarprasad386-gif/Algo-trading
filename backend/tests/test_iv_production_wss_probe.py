"""Protocol tests run with in-memory frames; no network, secrets or broker I/O."""
import base64
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("iv_probe", ROOT / "deploy/iv-page-wss-probe.py")
PROBE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROBE)


class PublicWssProbeTests(unittest.TestCase):
    def test_handshake_accept_validation(self):
        key = b"test-key"
        accept = base64.b64encode(hashlib.sha1(key + PROBE.GUID.encode()).digest())
        response = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n"
        PROBE.read_header(io.BytesIO(response), key)
        with self.assertRaises(PROBE.ProbeError):
            PROBE.read_header(io.BytesIO(response.replace(accept, b"wrong")), key)
        with self.assertRaises(PROBE.ProbeError):
            PROBE.read_header(io.BytesIO(b"HTTP/1.1 403 Forbidden\r\n\r\n"), key)

    def test_client_subscription_is_masked_and_server_message_parsed(self):
        msg = b'{"action":"subscribe","page":"iv-skew-flip"}'
        frame = PROBE.client_frame(msg)
        assert frame[:2] == bytes([0x81, 0x80 | len(msg)])
        key = frame[2:6]
        assert bytes(b ^ key[i % 4] for i, b in enumerate(frame[6:])) == msg
        data = b'{"type":"connected"}'
        assert PROBE.server_message(io.BytesIO(bytes([0x81, len(data)]) + data), None) == {"type": "connected"}
        with self.assertRaises(PROBE.ProbeError):
            PROBE.server_message(io.BytesIO(b"\x81\x80"), None)

    def test_snapshot_gate_checks_freshness_identity_and_safety(self):
        sample_ms = int(time.time() * 1000)
        frame = {"type": "page_update", "page": "iv-skew-flip", "event": "SNAPSHOT", "sequence": 0,
                 "data": {"runtime": {"status": "RUNNING"}, "market_open": False, "orders_enabled": False,
                          "sampled_at_ms": sample_ms}}
        assert PROBE.validate_snapshot(frame)["orders_off"] is True
        for change in ({"snapshot_status": "UNAVAILABLE"}, {"orders_enabled": True}, {"sampled_at_ms": sample_ms - 60000},
                       {"market_open": None}, {"runtime": None}):
            broken = {**frame, "data": {**frame["data"], **change}}
            with self.assertRaises(PROBE.ProbeError):
                PROBE.validate_snapshot(broken)
        with self.assertRaises(PROBE.ProbeError):
            PROBE.validate_snapshot({**frame, "page": "other"})


class MarketDeploymentCutoffTests(unittest.TestCase):
    def test_all_market_guards_protect_revised_derivative_close(self):
        for path in (".github/workflows/vps-deploy.yml", ".github/workflows/vps-frontend-deploy.yml",
                     "deploy/deploy-frontend-vps.sh"):
            source = (ROOT / path).read_text()
            assert '-lt 1530' not in source
            assert '"$IST_HHMM_NUM" -ge 915 && "$IST_HHMM_NUM" -lt 1545' in source
        for hhmm, expected in (("0914", 1), ("0915", 0), ("1530", 0), ("1544", 0), ("1545", 1)):
            result = subprocess.run(["bash", "-c", f'IST_HHMM_NUM=$((10#{hhmm})); [[ "$IST_HHMM_NUM" -ge 915 && "$IST_HHMM_NUM" -lt 1545 ]]'])
            assert result.returncode == expected
