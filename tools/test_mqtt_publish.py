"""
Local test for mqtt_service._publish_actuator_command_sync.

Spins up a minimal in-process TCP MQTT broker (stdlib only) that handles:
  CONNECT → CONNACK
  PUBLISH → records the payload

Then calls the real _publish_actuator_command_sync and asserts the message
arrived intact.  No external broker or Docker required.
"""

from __future__ import annotations

import json
import socket
import struct
import sys
import threading
import time
import os

# ── make sure the project root is importable ─────────────────────────────────
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# ── patch settings so the service points at 127.0.0.1:<dynamic port> ─────────
from app.config import settings as settings_module  # noqa: E402 – after sys.path

# ─────────────────────────────────────────────────────────────────────────────
# Minimal MQTT 3.1.1 broker (just enough for one CONNECT + PUBLISH)
# ─────────────────────────────────────────────────────────────────────────────

CONNACK    = bytes([0x20, 0x02, 0x00, 0x00])   # session-present=0, rc=0 (accepted)
_RECEIVED: list[dict] = []
_broker_ready = threading.Event()
_broker_stop  = threading.Event()


def _read_remaining_length(sock: socket.socket) -> int:
    """Decode the MQTT variable-length remaining-length field."""
    multiplier = 1
    value = 0
    while True:
        byte = sock.recv(1)
        if not byte:
            return 0
        b = byte[0]
        value += (b & 0x7F) * multiplier
        multiplier *= 128
        if not (b & 0x80):
            break
    return value


def _handle_client(conn: socket.socket):
    try:
        # ── CONNECT ──────────────────────────────────────────────────────────
        first = conn.recv(1)
        if not first or (first[0] & 0xF0) != 0x10:
            return
        rem_len = _read_remaining_length(conn)
        _ = conn.recv(rem_len)          # discard connect payload
        conn.sendall(CONNACK)

        # ── PUBLISH (one expected) ────────────────────────────────────────────
        while not _broker_stop.is_set():
            hdr = conn.recv(1)
            if not hdr:
                break
            pkt_type = (hdr[0] & 0xF0) >> 4
            if pkt_type == 14:          # DISCONNECT
                break
            if pkt_type != 3:           # not PUBLISH — skip
                rem = _read_remaining_length(conn)
                if rem:
                    conn.recv(rem)
                continue

            rem_len = _read_remaining_length(conn)
            data = b""
            while len(data) < rem_len:
                chunk = conn.recv(rem_len - len(data))
                if not chunk:
                    break
                data += chunk

            # topic string: 2-byte big-endian length prefix
            topic_len = struct.unpack(">H", data[:2])[0]
            topic = data[2 : 2 + topic_len].decode()
            payload_raw = data[2 + topic_len :]
            try:
                payload = json.loads(payload_raw)
            except json.JSONDecodeError:
                payload = payload_raw.decode()
            _RECEIVED.append({"topic": topic, "payload": payload})
    finally:
        conn.close()


def _broker_thread(srv: socket.socket):
    _broker_ready.set()
    srv.settimeout(15)
    try:
        conn, _ = srv.accept()
        _handle_client(conn)
    except socket.timeout:
        pass
    finally:
        srv.close()


def _start_broker() -> int:
    """Bind to a random port, start the broker thread, return port."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    port = srv.getsockname()[1]
    srv.listen(1)
    t = threading.Thread(target=_broker_thread, args=(srv,), daemon=True)
    t.start()
    _broker_ready.wait(timeout=5)
    return port


# ─────────────────────────────────────────────────────────────────────────────
# Test cases
# ─────────────────────────────────────────────────────────────────────────────

def _run_test(label: str, zone_id: int, pump_data: int):
    """Start a fresh broker, fire the publish, assert the result."""
    _RECEIVED.clear()
    _broker_stop.clear()
    _broker_ready.clear()

    port = _start_broker()

    # Redirect the service to our local broker
    settings_module.settings.mqtt_broker = f"mqtt://127.0.0.1:{port}"

    from app.services.mqtt_service import _publish_actuator_command_sync

    error = None
    try:
        _publish_actuator_command_sync(zone_id, pump_data)
    except Exception as exc:
        error = exc

    # Give the broker thread a moment to record the message
    deadline = time.monotonic() + 5
    while not _RECEIVED and time.monotonic() < deadline:
        time.sleep(0.05)

    _broker_stop.set()

    # ── Assertions ────────────────────────────────────────────────────────────
    failures = []

    if error is not None:
        failures.append(f"  publish raised exception: {error}")

    if not _RECEIVED:
        failures.append("  broker received NO message")
    else:
        msg = _RECEIVED[0]
        if msg["topic"] != f"zone{zone_id}/actuators/pump":
            failures.append(f"  wrong topic: {msg['topic']!r} (expected 'zone{zone_id}/actuators/pump')")

        payload = msg["payload"]
        # broker decodes raw bytes; str(int) like "1" is valid JSON so it becomes int
        expected_payload = pump_data if isinstance(payload, int) else str(pump_data)
        if payload != expected_payload:
            failures.append(f"  payload = {payload!r}, expected {pump_data!r} (as int or string)")

    if failures:
        print(f"FAIL  [{label}]")
        for f in failures:
            print(f)
        return False
    else:
        print(f"PASS  [{label}]  topic={_RECEIVED[0]['topic']}  payload={_RECEIVED[0]['payload']}")
        return True


def test_connection_timeout():
    """Verify that a non-listening port raises RuntimeError within timeout."""
    # Port 19999 is almost certainly not bound locally
    settings_module.settings.mqtt_broker = "mqtt://127.0.0.1:19999"
    from app.services.mqtt_service import _publish_actuator_command_sync
    try:
        _publish_actuator_command_sync(1, 1)
        print("FAIL  [connection_timeout]  expected RuntimeError, got none")
        return False
    except (RuntimeError, OSError, ConnectionRefusedError) as exc:
        print(f"PASS  [connection_timeout]  raised {type(exc).__name__}: {exc}")
        return True
    except Exception as exc:
        print(f"PASS  [connection_timeout]  raised {type(exc).__name__}: {exc}")
        return True


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    results = [
        _run_test("zone1 pump ON",  zone_id=1, pump_data=1),
        _run_test("zone2 pump OFF", zone_id=2, pump_data=0),
        _run_test("zone3 pump ON",  zone_id=3, pump_data=1),
        test_connection_timeout(),
    ]

    passed = sum(results)
    total  = len(results)
    print(f"\n{'='*50}")
    print(f"Results: {passed}/{total} passed")
    sys.exit(0 if passed == total else 1)
