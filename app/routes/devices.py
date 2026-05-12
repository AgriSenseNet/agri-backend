from fastapi import APIRouter, Depends, HTTPException

from app.middleware.auth import get_current_user
from app.services.kafka_consumer import get_device_statuses


router = APIRouter(prefix="/api/devices", tags=["Devices"])


@router.get("")
@router.get("/")
async def get_devices(user: dict = Depends(get_current_user)):
    """Return the latest device availability snapshot for all known zones."""
    statuses = get_device_statuses()
    return {"count": len(statuses), "devices": statuses}


@router.get("/{zone_id}")
async def get_device(zone_id: str, user: dict = Depends(get_current_user)):
    """Return the latest device availability snapshot for one zone."""
    status = get_device_statuses(zone=zone_id)
    if status is None:
        raise HTTPException(status_code=404, detail=f"Zone '{zone_id}' not found")
    return status