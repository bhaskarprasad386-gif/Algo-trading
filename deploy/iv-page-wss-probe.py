#!/usr/bin/env python3
"""Strict TLS, read-only IV page-push smoke probe. No broker subscriptions or orders."""
import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import sys
import time

HOST = "109.122.43.73"
PAGE = "iv-skew-flip"
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_FRAME = 8 * 1024 * 1024


class ProbeError(ValueError):
    """Static reason code, safe to emit without payloads."""


def read_exact(stream, count):
    data = stream.read(count)
    if len(data) != count:
        raise ProbeError("TRUNCATED_FRAME")
    return data


def read_header(stream, key):
    status = stream.readline(4097)
    if len(status) > 4096 or not status.endswith(b"\r\n"):
        raise ProbeError("INVALID_HTTP_HEADER")
    parts = status.split()
    if len(parts) < 2 or parts[0] != b"HTTP/1.1" or parts[1] != b"101":
        raise ProbeError("WSS_UPGRADE_REJECTED")
    headers = {}
    total = len(status)
    while True:
        line = stream.readline(4097)
        total += len(line)
        if total > 16384 or len(line) > 4096 or not line.endswith(b"\r\n"):
            raise ProbeError("INVALID_HTTP_HEADER")
        if line == b"\r\n":
            break
        name, sep, value = line.partition(b":")
        if not sep:
            raise ProbeError("INVALID_HTTP_HEADER")
        headers[name.strip().lower()] = value.strip()
    expected = base64.b64encode(hashlib.sha1(key + GUID.encode()).digest())
    if (headers.get(b"sec-websocket-accept") != expected
            or headers.get(b"upgrade", b"").lower() != b"websocket"
            or b"upgrade" not in [x.strip().lower() for x in headers.get(b"connection", b"").split(b",")]):
        raise ProbeError("WSS_UPGRADE_INVALID")


def client_frame(payload, opcode=1):
    if len(payload) >= 126:
        raise ProbeError("CLIENT_PROBE_FRAME_TOO_LARGE")
    mask = os.urandom(4)
    return bytes([0x80 | opcode, 0x80 | len(payload)]) + mask + bytes(v ^ mask[i % 4] for i, v in enumerate(payload))


def server_message(stream, transport):
    """Decode bounded, uncompressed UTF-8 JSON frames; no raw payload logging."""
    for _ in range(8):
        first, second = read_exact(stream, 2)
        if first & 0xF0 != 0x80 or second & 0x80:
            raise ProbeError("UNSUPPORTED_SERVER_FRAME")
        opcode = first & 0x0F
        count = second & 0x7F
        if count == 126:
            count = struct.unpack("!H", read_exact(stream, 2))[0]
        elif count == 127:
            count = struct.unpack("!Q", read_exact(stream, 8))[0]
        if count > MAX_FRAME or (opcode >= 8 and count > 125):
            raise ProbeError("OVERSIZED_SERVER_FRAME")
        data = read_exact(stream, count)
        if opcode == 9:
            transport.sendall(client_frame(data, 10))
            continue
        if opcode == 10:
            continue
        if opcode != 1:
            raise ProbeError("NO_TEXT_FRAME")
        obj = json.loads(data)
        if not isinstance(obj, dict):
            raise ProbeError("INVALID_JSON_OBJECT")
        return obj
    raise ProbeError("NO_TEXT_FRAME")


def validate_snapshot(frame):
    data = frame.get("data")
    if (frame.get("type") != "page_update" or frame.get("page") != PAGE
            or frame.get("event") != "SNAPSHOT"
            or type(frame.get("sequence")) is not int or frame["sequence"] < 0
            or not isinstance(data, dict) or data.get("snapshot_status") == "UNAVAILABLE"
            or data.get("orders_enabled") is not False
            or type(data.get("market_open")) is not bool
            or not isinstance(data.get("runtime"), dict)
            or type(data.get("sampled_at_ms")) is not int):
        raise ProbeError("IV_SNAPSHOT_NOT_AUTHORITATIVE")
    age = int(time.time() * 1000) - data["sampled_at_ms"]
    if not -2000 <= age <= 10000:
        raise ProbeError("IV_SNAPSHOT_STALE")
    return {"sequence": frame["sequence"], "market_open": data["market_open"],
            "snapshot_age_ms": age, "orders_off": True}


def probe():
    key = base64.b64encode(os.urandom(16))
    request = (
        f"GET /ws/page-updates HTTP/1.1\r\nHost: {HOST}\r\n"
        f"Origin: https://{HOST}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key.decode()}\r\nSec-WebSocket-Version: 13\r\n\r\n"
    )
    context = ssl.create_default_context()
    with socket.create_connection((HOST, 443), timeout=5) as raw:
        with context.wrap_socket(raw, server_hostname=HOST) as tls:
            tls.settimeout(5)
            with tls.makefile("rb") as stream:
                tls.sendall(request.encode("ascii"))
                read_header(stream, key)
                print("PUBLIC_IV_WSS_UPGRADE=PASS", flush=True)
                hello = server_message(stream, tls)
                if hello.get("type") != "connected" or PAGE not in hello.get("available_pages", []):
                    raise ProbeError("IV_PAGE_UNAVAILABLE")
                tls.sendall(client_frame(json.dumps({"action": "subscribe", "page": PAGE}).encode()))
                data = validate_snapshot(server_message(stream, tls))
                print("PUBLIC_IV_WSS_SNAPSHOT=PASS " + json.dumps(data, sort_keys=True), flush=True)
                tls.sendall(client_frame(b"\x03\xe8", 8))


if __name__ == "__main__":
    try:
        probe()
    except ProbeError as exc:
        print("PUBLIC_IV_WSS_RESULT=NOT_VERIFIED reason=" + str(exc))
        sys.exit(1)
    except Exception as exc:
        # No raw provider messages, tokens or payloads are printed.
        print("PUBLIC_IV_WSS_RESULT=NOT_VERIFIED error_type=" + type(exc).__name__)
        sys.exit(1)
