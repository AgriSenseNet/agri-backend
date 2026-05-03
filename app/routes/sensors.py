# app/routes/sensors.py
 
from fastapi import APIRouter, Depends, HTTPException
from app.middleware.auth import get_current_user
from app.services.kafka_consumer import zone_states
 
router = APIRouter(prefix="/api/sensors", tags=["Sensors"])
 
 
@router.get("/")
async def get_all_sensors(user: dict = Depends(get_current_user)):
    """Return all zones with their latest aggregated readings."""
    zones = list(zone_states.values())
    return {"count": len(zones), "zones": zones}
 
 
@router.get("/{zone_id}")
async def get_zone(zone_id: str, user: dict = Depends(get_current_user)):
    """Return aggregated readings for one zone."""
    if zone_id not in zone_states:
        raise HTTPException(status_code=404, detail=f"Zone {zone_id} not found")
    return zone_states[zone_id]