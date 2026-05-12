from pydantic import BaseModel, field_validator
from typing import Optional, Dict


class KafkaMessage(BaseModel):
    """
    Exactly matches ONE Kafka message from C1.
    C1 sends one message per sensor per zone.
    """
    zone: str
    sensor: str
    value: float
    unit: str
    ts: int     # Unix timestamp in milliseconds
    source: Optional[str] = None
    original_topic: Optional[str] = None
    original_ts: Optional[int] = None
    replay_ts: Optional[int] = None

    @field_validator("zone", "sensor")
    @classmethod
    def must_not_be_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("must not be empty")
        return v


class DeviceStatusMessage(BaseModel):
    zone: str
    status: str
    ts: int

    @field_validator("zone", "status")
    @classmethod
    def must_not_be_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value

    @field_validator("status")
    @classmethod
    def validate_status(cls, value: str) -> str:
        normalized = value.strip().lower()
        if normalized not in {"online", "offline"}:
            raise ValueError("status must be 'online' or 'offline'")
        return normalized


class LogMessage(BaseModel):
    zone: str
    ts: int
    type: str
    msg: str

    @field_validator("zone", "type", "msg")
    @classmethod
    def must_not_be_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value


class NetworkMessage(BaseModel):
    """Matches one Kafka message from the iot-network topic."""
    zone: str
    metric: str
    value: float
    unit: str
    ts: int  # Unix timestamp in milliseconds

    @field_validator("zone", "metric", "unit")
    @classmethod
    def must_not_be_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("must not be empty")
        return v

    @field_validator("metric")
    @classmethod
    def validate_metric(cls, v: str) -> str:
        allowed = {"gprs_signal_dbm", "wifi_signal_dbm"}
        if v not in allowed:
            raise ValueError(f"metric must be one of {allowed}")
        return v


class ZoneState(BaseModel):
    """
    Aggregated state of all sensors in one zone.
    Built by combining multiple KafkaMessages.
    Fields are Optional because sensors arrive independently.
    """
    zone: str

    # Environmental
    temperature: Optional[float] = None          # °C  — air temperature
    soil_temperature: Optional[float] = None     # °C
    humidity: Optional[float] = None             # %   — relative humidity
    pressure: Optional[float] = None             # hPa — atmospheric pressure
    rainfall: Optional[float] = None             # mm

    # Soil & Water
    soil_moisture: Optional[float] = None        # %
    water_level: Optional[float] = None          # cm

    # Light
    lux: Optional[float] = None

    # Per-sensor units (populated from Kafka message "unit" field)
    units: Optional[Dict[str, str]] = None

    # ISO-8601 timestamp of last Kafka message for this zone
    last_updated: Optional[str] = None
    # Unix ms — lets the frontend detect stale zones without parsing ISO strings
    last_updated_ts: Optional[int] = None
