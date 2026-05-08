from pydantic import BaseModel, Field
from typing import Optional, Literal


Severity = Literal["low", "medium", "high"]


class Alert(BaseModel):
    id: str
    type: str
    severity: Severity = "low"
    message: str
    zone: Optional[str] = None
    ts: int = Field(..., description="Unix timestamp in ms")
    read: bool = False

