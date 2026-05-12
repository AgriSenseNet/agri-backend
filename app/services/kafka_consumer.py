# app/services/kafka_consumer.py

import json
import asyncio
import logging
from collections import deque
from datetime import datetime, timezone
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError
from pydantic import ValidationError
from app.config.settings import settings
from app.models.sensor import DeviceStatusMessage, KafkaMessage, LogMessage, NetworkMessage

log = logging.getLogger(__name__)

# Latest aggregated state per zone — what the frontend polls/subscribes to
zone_states: dict = {}

# Latest device connectivity status per zone.
zone_device_statuses: dict = {}

# Rolling recent log events for dashboard inspection.
recent_logs: deque = deque(maxlen=100)

# Latest network signal state per zone — keyed by zone name.
zone_network_states: dict = {}

# Rolling history: zone_history["zone1"]["soil_moisture"] = deque of last 30 readings
# Each reading: {"value": float, "unit": str, "ts": int}
zone_history: dict = {}

# Connection status — exposed via /health for debugging
kafka_status: dict = {
    "connected": False,
    "error": None,
    "messages_received": 0,
    "topics": {
        settings.kafka_sensor_topic: 0,
        settings.kafka_device_status_topic: 0,
        settings.kafka_logs_topic: 0,
        settings.kafka_network_topic: 0,
    },
}

_consumer_task: asyncio.Task | None = None
_shutdown = False

_HISTORY_MAXLEN = 30
_RECONNECT_BASE_DELAY = 5    # seconds
_RECONNECT_MAX_DELAY = 60    # seconds


async def start_kafka():
    global _consumer_task, _shutdown
    _shutdown = False
    _consumer_task = asyncio.create_task(_run_with_reconnect())
    print(
        "[Kafka] Consumer task started — "
        f"broker={settings.kafka_broker} topics={','.join(settings.kafka_topics)}"
    )


async def stop_kafka():
    global _shutdown
    _shutdown = True
    if _consumer_task:
        _consumer_task.cancel()
        try:
            await _consumer_task
        except asyncio.CancelledError:
            pass
    print("[Kafka] Consumer stopped")


async def _run_with_reconnect():
    """Reconnect loop with exponential backoff — keeps consumer alive across Kafka restarts."""
    delay = _RECONNECT_BASE_DELAY
    while not _shutdown:
        consumer = AIOKafkaConsumer(
            *settings.kafka_topics,
            bootstrap_servers=settings.kafka_broker,
            group_id=settings.kafka_group_id,
            value_deserializer=lambda m: m,   # raw bytes; we validate below
            auto_offset_reset="latest",
        )
        try:
            await consumer.start()
            kafka_status["connected"] = True
            kafka_status["error"] = None
            print(
                "[Kafka] Connected — "
                f"broker={settings.kafka_broker} topics={','.join(settings.kafka_topics)}"
            )
            delay = _RECONNECT_BASE_DELAY
            await _consume_loop(consumer)
        except asyncio.CancelledError:
            await consumer.stop()
            return
        except (KafkaConnectionError, Exception) as exc:
            kafka_status["connected"] = False
            kafka_status["error"] = str(exc)
            print(f"[Kafka] Connection error: {exc} — retrying in {delay}s")
        finally:
            try:
                await consumer.stop()
            except Exception:
                pass

        kafka_status["connected"] = False
        if _shutdown:
            return
        await asyncio.sleep(delay)
        delay = min(delay * 2, _RECONNECT_MAX_DELAY)


async def _consume_loop(consumer: AIOKafkaConsumer):
    """
    Process messages from Kafka. Each message is ONE sensor reading:
      {"zone":"zone1","sensor":"soil_moisture","value":42.0,"unit":"%","ts":1746172800000}

    Aggregates into zone_states and maintains a rolling zone_history.
    """
    async for message in consumer:
        if _shutdown:
            break
        _process_message(message.value, message.topic)


def _update_state(raw: bytes) -> str | None:
    """
    Parse and validate a raw Kafka message, update zone_states and zone_history.
    Returns the zone name on success, None on parse/validation failure.
    Pure synchronous — safe to call from tests without an event loop.
    """
    # --- Parse JSON ---
    try:
        data = json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        log.warning(f"[Kafka] Malformed message — {exc}")
        return None

    # --- Validate with Pydantic ---
    try:
        msg = KafkaMessage(**data)
    except ValidationError as exc:
        log.warning(f"[Kafka] Invalid message schema — {exc.error_count()} error(s): {data}")
        return None

    zone = msg.zone
    sensor = msg.sensor

    # --- Update zone_states ---
    if zone not in zone_states:
        zone_states[zone] = {"zone": zone}

    zone_states[zone][sensor] = msg.value
    zone_states[zone].setdefault("units", {})[sensor] = msg.unit
    zone_states[zone]["last_updated"] = datetime.fromtimestamp(
        msg.ts / 1000, tz=timezone.utc
    ).isoformat()
    zone_states[zone]["last_updated_ts"] = msg.ts   # Unix ms for stale-data checks

    kafka_status["messages_received"] += 1
    print(f"[Kafka] {zone}/{sensor} = {msg.value} {msg.unit}")

    # --- Update zone_history ---
    zone_hist = zone_history.setdefault(zone, {})
    if sensor not in zone_hist:
        zone_hist[sensor] = deque(maxlen=_HISTORY_MAXLEN)
    zone_hist[sensor].append({"value": msg.value, "unit": msg.unit, "ts": msg.ts})

    return zone


def _update_device_status(raw: bytes) -> str | None:
    try:
        data = json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        log.warning(f"[Kafka] Malformed device status message — {exc}")
        return None

    try:
        msg = DeviceStatusMessage(**data)
    except ValidationError as exc:
        log.warning(f"[Kafka] Invalid device status schema — {exc.error_count()} error(s): {data}")
        return None

    zone = msg.zone
    new_status = msg.status
    timestamp_ms = msg.ts

    # Get previous state (if any)
    previous = zone_device_statuses.get(zone)
    previous_status = previous.get("status") if previous else None
    previous_last_online_ts = previous.get("last_online_ts") if previous else None
    previous_last_offline_ts = previous.get("last_offline_ts") if previous else None

    # Detect transitions and update timestamps
    last_online_ts = previous_last_online_ts
    last_offline_ts = previous_last_offline_ts

    if new_status == "online":
        # Device came online
        if previous_status != "online":
            # Transition: offline → online
            last_online_ts = timestamp_ms
        # Keep previous last_offline_ts unchanged
    elif new_status == "offline":
        # Device went offline
        if previous_status == "online":
            # Transition: online → offline
            last_offline_ts = timestamp_ms
        # Keep previous last_online_ts unchanged

    # Store updated state
    zone_device_statuses[zone] = {
        "zone": zone,
        "status": new_status,
        "ts": timestamp_ms,
        "last_online_ts": last_online_ts,
        "last_offline_ts": last_offline_ts,
        "last_updated": datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).isoformat(),
    }
    kafka_status["messages_received"] += 1
    kafka_status["topics"][settings.kafka_device_status_topic] += 1
    print(f"[Kafka] {zone} status = {new_status} (last_online_ts={last_online_ts}, last_offline_ts={last_offline_ts})")
    return zone


def _append_log_event(raw: bytes) -> dict | None:
    try:
        data = json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        log.warning(f"[Kafka] Malformed log message — {exc}")
        return None

    if "ts" not in data:
        data["ts"] = int(datetime.now(tz=timezone.utc).timestamp())

    try:
        msg = LogMessage(**data)
    except ValidationError as exc:
        log.warning(f"[Kafka] Invalid log schema — {exc.error_count()} error(s): {data}")
        return None

    event = msg.model_dump()
    recent_logs.appendleft(event)
    kafka_status["messages_received"] += 1
    kafka_status["topics"][settings.kafka_logs_topic] += 1
    return event


def _update_network_state(raw: bytes) -> str | None:
    """Parse and store a network signal message from the iot-network topic."""
    try:
        data = json.loads(raw.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        log.warning(f"[Kafka] Malformed network message — {exc}")
        return None

    try:
        msg = NetworkMessage(**data)
    except ValidationError as exc:
        log.warning(f"[Kafka] Invalid network message schema — {exc.error_count()} error(s): {data}")
        return None

    zone = msg.zone
    if zone not in zone_network_states:
        zone_network_states[zone] = {"zone": zone}

    zone_network_states[zone][msg.metric] = msg.value
    zone_network_states[zone]["unit"] = msg.unit
    zone_network_states[zone]["ts"] = msg.ts
    zone_network_states[zone]["last_updated"] = datetime.fromtimestamp(
        msg.ts / 1000, tz=timezone.utc
    ).isoformat()

    kafka_status["messages_received"] += 1
    print(f"[Kafka] {zone}/{msg.metric} = {msg.value} {msg.unit}")
    return zone


def _process_message(raw: bytes, topic: str | None = None):
    """Called from the async consume loop — dispatches by Kafka topic."""
    resolved_topic = topic or settings.kafka_sensor_topic

    if resolved_topic == settings.kafka_sensor_topic:
        zone = _update_state(raw)
        if zone:
            kafka_status["topics"][settings.kafka_sensor_topic] += 1
            asyncio.create_task(_post_process(zone))
        return

    if resolved_topic == settings.kafka_device_status_topic:
        zone = _update_device_status(raw)
        if zone:
            asyncio.create_task(_post_process_device_status(zone))
        return

    if resolved_topic == settings.kafka_logs_topic:
        event = _append_log_event(raw)
        if event:
            asyncio.create_task(_post_process_log_event(event))
        return

    if resolved_topic == settings.kafka_network_topic:
        zone = _update_network_state(raw)
        if zone:
            kafka_status["topics"][settings.kafka_network_topic] += 1
            asyncio.create_task(_post_process_network(zone))
        return

    log.warning(f"[Kafka] Ignoring message from unexpected topic '{resolved_topic}'")


async def _post_process(zone: str):
    state = zone_states.get(zone)
    if not state:
        return

    from app.services.socket_service import broadcast_sensor_update
    await broadcast_sensor_update(state)

    try:
        from app.services.alert_service import evaluate_zone_rules
        await evaluate_zone_rules(state)
    except Exception as exc:
        log.error(f"[Alerts] Rule evaluation error: {exc}")


async def _post_process_device_status(zone: str):
    status = zone_device_statuses.get(zone)
    if not status:
        return

    from app.services.socket_service import broadcast_device_status_update
    await broadcast_device_status_update(status)


async def _post_process_log_event(event: dict):
    from app.services.socket_service import broadcast_log_event
    await broadcast_log_event(event)


async def _post_process_network(zone: str):
    state = zone_network_states.get(zone)
    if not state:
        return
    from app.services.socket_service import broadcast_network_update
    await broadcast_network_update(state)


def get_device_statuses(zone: str | None = None) -> dict | list[dict] | None:
    """Return current device status snapshots."""
    if zone is not None:
        return zone_device_statuses.get(zone)
    return list(zone_device_statuses.values())


def get_recent_logs(zone: str | None = None, limit: int = 100) -> list[dict]:
    """Return recent log events, optionally filtered by zone."""
    events = list(recent_logs)
    if zone is not None:
        events = [event for event in events if event.get("zone") == zone]
    return events[:limit]


def get_zone_history(zone: str, sensor: str | None = None, limit: int = 30) -> dict:
    """
    Return recent readings for a zone.
    If sensor is given, return only that sensor's history.
    """
    hist = zone_history.get(zone, {})
    if sensor:
        readings = list(hist.get(sensor, []))[-limit:]
        return {sensor: readings}
    return {s: list(deque(readings, maxlen=limit)) for s, readings in hist.items()}
