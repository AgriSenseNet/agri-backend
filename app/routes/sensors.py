from fastapi import APIRouter, Depends, HTTPException, Query
from app.middleware.auth import get_current_user
from app.services.kafka_consumer import zone_states, get_zone_history

router = APIRouter(prefix="/api/sensors", tags=["Sensors"])

_STALE_THRESHOLD_MS = 5 * 60 * 1000   # zone data older than 5 min is flagged stale


def _annotate_stale(zone: dict) -> dict:
    """Attach a 'stale' flag so the frontend can show a warning for dead sensors."""
    import time
    ts = zone.get("last_updated_ts")
    zone["stale"] = ts is None or (int(time.time() * 1000) - ts) > _STALE_THRESHOLD_MS
    return zone


@router.get("/")
async def get_all_sensors(user: dict = Depends(get_current_user)):
    """Return all zones with their latest aggregated readings."""
    zones = [_annotate_stale(dict(z)) for z in zone_states.values()]
    return {"count": len(zones), "zones": zones}


@router.get("/{zone_id}")
async def get_zone(zone_id: str, user: dict = Depends(get_current_user)):
    """Return aggregated readings for one zone."""
    if zone_id not in zone_states:
        raise HTTPException(status_code=404, detail=f"Zone '{zone_id}' not found")
    return _annotate_stale(dict(zone_states[zone_id]))


@router.get("/{zone_id}/history")
async def get_zone_history(
    zone_id: str,
    sensor: str | None = Query(default=None, description="Filter to a single sensor name"),
    limit: int = Query(default=30, ge=1, le=100, description="Max readings to return"),
    user: dict = Depends(get_current_user),
):
    """
    Return recent sensor readings for a zone (up to `limit` per sensor).
    Useful for trend charts in the analytics dashboard.

    Example response:
      { "zone": "zone1", "history": { "soil_moisture": [{"value": 42, "unit": "%", "ts": 1746...}, ...] } }
    """
    if zone_id not in zone_states:
        raise HTTPException(status_code=404, detail=f"Zone '{zone_id}' not found")

    history = get_zone_history(zone_id, sensor=sensor, limit=limit)
    return {"zone": zone_id, "history": history}
