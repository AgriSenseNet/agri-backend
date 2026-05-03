from pydantic import BaseModel      #used for data validation, automatic type checking, converting JSON to Python objects.
from typing import Optional         #used to indicate that a field can be None (optional). For example, in ZoneState, not all sensors may be present in every Kafka message, so we want to allow for partial updates.
 
 
class KafkaMessage(BaseModel):      #one object of this class will represent one kafka message from C1.
    """
    Exactly matches ONE Kafka message from C1.
    C1 sends one message per sensor per zone.
    """
    zone: str              # "zone1" or "zone2"
    sensor: str            # "soil_moisture", "temperature", etc.
    value: float           # the reading value
    unit: str              # "%", "°C", "hPa", "cm"
    ts: int                # Unix timestamp in milliseconds
 
 
class ZoneState(BaseModel):         #one object of this class represents the full current state of a zone built by combining multiple kafka messages. This is what the frontend receives when it calls the API.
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
# If fields were not Optional. the program would crash when data for a sensor is missing in a Kafka message. By making them Optional, we can create ZoneState objects even if some sensor data is missing, and update the available fields as new Kafka messages arrive.