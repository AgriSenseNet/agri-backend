from pydantic import BaseModel          #used for data validation, automatic type checking, converting JSON to Python objects.

class IrrigationZone(BaseModel):        #the current state of one irrigation zone. This is what the frontend receives when it calls the API.
    id: int                             
    name: str
    status: str = "idle"                #Default 
    moisture: float = 0.0               #Default
    duration: int = 15                  #Default
    last_watered: str = "unknown"       #Default
#Default = If no value is provided, it automatically becomes "idle".

class TriggerRequest(BaseModel):        #this represents what the frontend sends when a user triggers irrigation.
    """POST body for toggling irrigation """
    zone_id: int

    # Optional fields accepted for client compatibility (web/mobile)
    action: str | None = None
    reason: str | None = None
    duration: int | None = None         # minutes; overrides zone default when provided
