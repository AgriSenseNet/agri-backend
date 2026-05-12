from fastapi import APIRouter, Depends, Query
from app.middleware.auth import get_current_user
from app.services.influxdb_service import get_latest_by_zone, get_zone_history, ping

router = APIRouter(prefix="/api/telemetry", tags=["Telemetry"])


@router.get("/zones")
async def telemetry_zones(user: dict = Depends(get_current_user)):
    """Latest sensor snapshot per zone from InfluxDB — used by the map overlay."""
    data = await get_latest_by_zone()
    return {"zones": data}


@router.get("/history")
async def telemetry_history(
    zone: str = Query(..., description="Zone ID e.g. zone1"),
    field: str = Query(..., description="Sensor field e.g. soil_moisture"),
    start: str = Query(..., description="RFC3339 start timestamp e.g. 2025-05-12T00:00:00Z"),
    stop: str = Query(..., description="RFC3339 stop timestamp e.g. 2025-05-13T00:00:00Z"),
    user: dict = Depends(get_current_user),
):
    """Time-series for one field in one zone — hourly aggregates in the given window."""
    points = await get_zone_history(zone, field, start, stop)
    return {"zone": zone, "field": field, "points": points}


@router.get("/health")
async def telemetry_health(user: dict = Depends(get_current_user)):
    """Ping InfluxDB to confirm connectivity."""
    return await ping()
