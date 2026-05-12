"""Application settings loaded from environment/.env with Kubernetes-friendly fallbacks."""

from pathlib import Path
from pydantic_settings import BaseSettings


DEFAULT_KAFKA_BROKER = "kafka.cropwise.garden:9095"
DEFAULT_MQTT_BROKER = "mqtt://localhost:1883"
DEFAULT_POSTGRES_HOST = "postgres-postgresql.postgres.svc.cluster.local"


def _read_kafka_bootstrap_from_secret_file() -> str | None:
    """Return Kafka bootstrap servers from mounted secret file if available."""
    candidate_paths = (
        Path("/var/run/secrets/agri-backend-connections/kafka-bootstrap-servers"),
        Path("/etc/secrets/kafka-bootstrap-servers"),
    )

    for path in candidate_paths:
        try:
            if path.is_file():
                value = path.read_text(encoding="utf-8").strip()
                if value:
                    return value
        except OSError:
            continue
    return None


def _read_mqtt_broker_from_secret_file() -> str | None:
    """Return the Mosquitto broker link from a mounted secret file if available."""
    candidate_paths = (
        Path("/var/run/secrets/agri-backend-connections/mosquitto-broker-link"),
        Path("/etc/secrets/mosquitto-broker-link"),
    )

    for path in candidate_paths:
        try:
            if path.is_file():
                value = path.read_text(encoding="utf-8").strip()
                if value:
                    return value
        except OSError:
            continue
    return None

class Settings(BaseSettings):       #Settings class definition using Pydantic's BaseSettings to load configuration values from .env file
    port: int = 3001                                #Default values used if .env does not override them
    frontend_url: str = "http://localhost:5173"     #Default values used if .env does not override them
    kafka_broker: str = DEFAULT_KAFKA_BROKER #Default values used if .env does not override them
    kafka_bootstrap_servers: str | None = None
    kafka_topic: str = "iot-sensors"
    kafka_sensor_topic: str = "iot-sensors"
    kafka_device_status_topic: str = "iot-device-status"
    kafka_logs_topic: str = "iot-logs"
    kafka_network_topic: str = "iot-network"
    kafka_group_id: str = "c3-dashboard-group"
    mqtt_broker: str = DEFAULT_MQTT_BROKER
    mqtt_broker_url: str | None = None
    c2_api_url: str = "http://localhost:8000"
    auth_mode: str = "keycloak"
    keycloak_url: str = "https://keycloak.cropwise.garden"
    keycloak_realm: str = "smartfarm"

    @property
    def kafka_topics(self) -> tuple[str, str, str, str]:
        return (
            self.kafka_sensor_topic or self.kafka_topic,
            self.kafka_device_status_topic,
            self.kafka_logs_topic,
            self.kafka_network_topic,
        )

    # InfluxDB
    influxdb_url: str = "https://influxdb.cropwise.garden"
    influxdb_token: str = "my-super-secret-auth-token"
    influxdb_org: str = "smart_agri"
    influxdb_bucket: str = "sensor_data"

    # PostgreSQL — the ML inference cron jobs write predictions and anomaly_events here.
    postgres_host: str = DEFAULT_POSTGRES_HOST
    postgres_port: int = 5432
    postgres_db: str = "smart_agri_c2"
    postgres_user: str = "postgres"
    postgres_password: str = "test"
    postgres_min_pool_size: int = 1
    postgres_max_pool_size: int = 5

    # Frontend zone → DB field_id mapping. The Kafka pipeline uses zone1/zone2 but
    # the ML pipeline keys everything by field_001/field_002 in Postgres.
    zone_to_field_id: dict[str, str] = {
        "zone1": "field_001",
        "zone2": "field_002",
    }

    def resolve_field_id(self, key: str) -> str:
        """Translate a frontend zone (e.g. 'zone1') to a DB field_id ('field_001').
        Pass-through if already in field_id form."""
        if not key:
            return key
        return self.zone_to_field_id.get(key, key)

    class Config:
        env_file = ".env"           #loads variables from .env file
        case_sensitive = False      #makes environment variable names case-insensitive. Eg: "PORT" and "port" will be treated the same. This is useful for consistency across different environments and platforms.

#singleton instance of the settings
settings = Settings()

if settings.kafka_topic and settings.kafka_sensor_topic == "iot-sensors":
    settings.kafka_sensor_topic = settings.kafka_topic

# Prefer explicit bootstrap server config from GitOps/K8s secret mapping.
if settings.kafka_bootstrap_servers:
    settings.kafka_broker = settings.kafka_bootstrap_servers
elif settings.kafka_broker == DEFAULT_KAFKA_BROKER:
    kafka_from_secret = _read_kafka_bootstrap_from_secret_file()
    if kafka_from_secret:
        settings.kafka_broker = kafka_from_secret

if settings.mqtt_broker_url:
    settings.mqtt_broker = settings.mqtt_broker_url
elif settings.mqtt_broker == DEFAULT_MQTT_BROKER:
    mqtt_from_secret = _read_mqtt_broker_from_secret_file()
    if mqtt_from_secret:
        settings.mqtt_broker = mqtt_from_secret

