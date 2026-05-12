from __future__ import annotations

import asyncio
import json
import threading
from dataclasses import dataclass
from urllib.parse import urlparse

import paho.mqtt.client as mqtt

from app.config.settings import settings


MQTT_TOPIC = "iot-actuators"


@dataclass(frozen=True)
class MqttConnectionInfo:
    host: str
    port: int
    secure: bool = False
    username: str | None = None
    password: str | None = None


def _parse_mqtt_broker(raw_value: str) -> MqttConnectionInfo:
    parsed = urlparse(raw_value)
    if parsed.scheme in {"mqtt", "mqtts"} and parsed.hostname:
        return MqttConnectionInfo(
            host=parsed.hostname,
            port=parsed.port or (8883 if parsed.scheme == "mqtts" else 1883),
            secure=parsed.scheme == "mqtts",
            username=parsed.username,
            password=parsed.password,
        )

    host = raw_value
    port = 1883
    if ":" in raw_value and not raw_value.startswith("["):
        host, port_str = raw_value.rsplit(":", 1)
        if port_str.isdigit():
            port = int(port_str)

    return MqttConnectionInfo(host=host, port=port)


def _publish_actuator_command_sync(zone_id: int, data: int) -> None:
    broker = _parse_mqtt_broker(settings.mqtt_broker)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

    connected_event = threading.Event()

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            connected_event.set()

    client.on_connect = on_connect

    if broker.username is not None:
        client.username_pw_set(broker.username, broker.password)

    if broker.secure:
        client.tls_set()

    client.connect(broker.host, broker.port, keepalive=60)
    client.loop_start()

    if not connected_event.wait(timeout=10):
        client.loop_stop()
        raise RuntimeError(
            f"MQTT connection timeout after 10s — broker={broker.host}:{broker.port}"
        )

    payload = json.dumps({"zone": f"zone{zone_id}/actuators/pump", "data": data})
    msg_info = client.publish(MQTT_TOPIC, payload)
    msg_info.wait_for_publish(timeout=5)

    client.disconnect()
    client.loop_stop()


async def publish_actuator_command(zone_id: int, data: int) -> None:
    """Publish a pump command to the MQTT actuator topic."""
    await asyncio.to_thread(_publish_actuator_command_sync, zone_id, data)