# app/models/sensor.py
 
from pydantic import BaseModel
from typing import Optional
 
 
class KafkaMessage(BaseModel):
    """
    Exactly matches ONE Kafka message from C1.
    C1 sends one message per sensor per zone.
    """
    zone: str              # "zone1" or "zone2"
    sensor: str            # "soil_moisture", "temperature", etc.
    value: float           # the reading value
    unit: str              # "%", "°C", "hPa", "cm"
    ts: int                # Unix timestamp in milliseconds
 
 
class ZoneState(BaseModel):
    """
    Aggregated state of all sensors in one zone.
    This is what the frontend receives.
    Built by combining multiple KafkaMessages.
    """
    zone: str
    soil_moisture: Optional[float] = None
    temperature: Optional[float] = None
    soil_temperature: Optional[float] = None
    humidity: Optional[float] = None
    pressure: Optional[float] = None
    water_level: Optional[float] = None
    rainfall: Optional[float] = None
    last_updated: Optional[str] = None   # human-readable timestamp

# Check out why all fields in ZoneState are Optional. Hint: not all sensors may be present in every Kafka message, and we want to allow for partial updates.