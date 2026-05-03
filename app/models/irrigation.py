from pydantic import BaseModel

class IrrigationZone(BaseModel):
    id: int 
    name: str
    status: str = "idle"
    moisture: float = 0.0
    duration: int = 15
    last_watered: str = "unknown"


class TriggerRequest(BaseModel):
    """POST body for toggling irrigation """
    zone_id: int