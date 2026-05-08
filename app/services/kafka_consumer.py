# app/services/kafka_consumer.py
 
import json
import asyncio
from datetime import datetime, timezone
from aiokafka import AIOKafkaConsumer
from app.config.settings import settings
 
# Store: latest state per zone (what the frontend displays)
zone_states: dict = {}
 
_consumer = None
 
 
async def start_kafka():
    global _consumer
    try:
        _consumer = AIOKafkaConsumer(
            settings.kafka_topic,                # "iot-sensors"
            bootstrap_servers=settings.kafka_broker,  # "kafka.cropwise.garden:9094"
            group_id=settings.kafka_group_id,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
        )
        await _consumer.start()
        print(f"[Kafka] Connected to {settings.kafka_broker}")
        print(f"[Kafka] Subscribed to: {settings.kafka_topic}")
        asyncio.create_task(_consume_loop())
    except Exception as e:
        print(f"[Kafka] Failed to connect: {e}")
        print("[Kafka] Server still works, but no live sensor data.")
 
 
async def _consume_loop():
    """
    Each Kafka message has ONE sensor reading:
      {"zone":"zone1","sensor":"soil_moisture","value":42,"unit":"%","ts":...}
 
    We aggregate them into zone_states:
      zone_states["zone1"] = {
          "zone": "zone1",
          "soil_moisture": 42,
          "temperature": 24.5,
          "humidity": 55,
          ...etc
      }
    """
    try:
        async for message in _consumer:
            data = message.value
            zone = data.get("zone")
            sensor = data.get("sensor")
            value = data.get("value")
            ts = data.get("ts")
 
            if not zone or not sensor:
                continue
 
            # Create zone entry if first time seeing this zone
            if zone not in zone_states:
                zone_states[zone] = {"zone": zone}
 
            # Update the specific sensor value
            zone_states[zone][sensor] = value
 
            # Convert Unix ms timestamp to readable format
            if ts:
                dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
                zone_states[zone]["last_updated"] = dt.strftime("%H:%M:%S")
 
            print(f"[Kafka] {zone}/{sensor} = {value}")
 
            # Broadcast updated zone state to all connected frontends
            from app.services.socket_service import broadcast_sensor_update
            await broadcast_sensor_update(zone_states[zone])

            # Evaluate alert rules from latest zone state
            try:
                from app.services.alert_service import evaluate_zone_rules
                await evaluate_zone_rules(zone_states[zone])
            except Exception as e:
                print(f"[Alerts] Rule evaluation error: {e}")
 
    except asyncio.CancelledError:
        pass
    except Exception as e:
        print(f"[Kafka] Consumer error: {e}")
 
 
async def stop_kafka():
    if _consumer:
        await _consumer.stop()
        print("[Kafka] Disconnected")