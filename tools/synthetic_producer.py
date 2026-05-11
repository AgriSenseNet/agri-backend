"""
Synthetic Kafka producer — streams fake sensor readings to iot-sensors topic.

Usage:
  # Stream to the real cluster (default)
  python3 tools/synthetic_producer.py

  # Stream to a local broker
  KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python3 tools/synthetic_producer.py

  # Faster rounds for quick testing
  PUBLISH_INTERVAL_S=0.2 python3 tools/synthetic_producer.py
"""

import json
import os
import time
import random
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.cropwise.garden:9095")
TOPIC             = os.getenv("KAFKA_TOPIC", "iot-sensors")
PUBLISH_INTERVAL  = float(os.getenv("PUBLISH_INTERVAL_S", "1.0"))

SENSORS = [
    ("zone1", "soil_temperature", "°C"),
    ("zone1", "water_level",      "cm"),
    ("zone1", "soil_moisture",    "%"),
    ("zone1", "rainfall",         "%"),
    ("zone1", "temperature",      "°C"),
    ("zone1", "pressure",         "hPa"),
    ("zone1", "humidity",         "%"),
    ("zone1", "lux",              "lux"),
    ("zone2", "soil_temperature", "°C"),
    ("zone2", "water_level",      "cm"),
    ("zone2", "soil_moisture",    "%"),
    ("zone2", "rainfall",         "%"),
    ("zone2", "temperature",      "°C"),
    ("zone2", "humidity",         "%"),
]

VALUE_RANGES = {
    "soil_temperature": (10.0,  35.0),
    "water_level":      (0.0,  100.0),
    "soil_moisture":    (20.0,  80.0),
    "rainfall":         (0.0,  100.0),
    "temperature":      (15.0,  40.0),
    "pressure":         (950.0, 1050.0),
    "humidity":         (30.0,  90.0),
    "lux":              (0.0,  100000.0),
}


def generate_value(sensor: str) -> float:
    lo, hi = VALUE_RANGES[sensor]
    return round(random.uniform(lo, hi), 2)


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        security_protocol="PLAINTEXT",
        api_version=(2, 8, 0),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"[Producer] Connected to {BOOTSTRAP_SERVERS}")
    print(f"[Producer] Streaming to topic '{TOPIC}' every {PUBLISH_INTERVAL}s — Ctrl+C to stop\n")

    try:
        while True:
            ts = int(time.time() * 1000)
            for zone, sensor, unit in SENSORS:
                payload = {
                    "zone":   zone,
                    "sensor": sensor,
                    "value":  generate_value(sensor),
                    "unit":   unit,
                    "ts":     ts,
                }
                producer.send(TOPIC, value=payload)
                print(f"  → {json.dumps(payload)}")

            producer.flush()
            print(f"[{ts}] Round complete — sleeping {PUBLISH_INTERVAL}s\n")
            time.sleep(PUBLISH_INTERVAL)

    except KeyboardInterrupt:
        print("\n[Producer] Stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
