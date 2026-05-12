"""
Field metadata route — exposes the `fields` table so the frontend can read
crop_type / lat / lon / soil_ph instead of hardcoding values per zone.
"""
from fastapi import APIRouter, Depends, HTTPException

from app.config.settings import settings
from app.middleware.auth import get_current_user
from app.services.postgres_service import fetch_field, get_pool

router = APIRouter(prefix="/api/fields", tags=["Fields"])


@router.get("/")
async def list_fields(user: dict = Depends(get_current_user)):
    """Return every field row keyed by both field_id and zone label."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT field_id, crop_type, planting_date, lat, lon, soil_ph,
                       field_capacity_vwc
                FROM fields
                ORDER BY field_id
                """
            )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"postgres unavailable: {exc}")

    out = []
    # Build reverse mapping field_id → zone so the frontend can join with sensor state.
    field_to_zone = {v: k for k, v in settings.zone_to_field_id.items()}
    for r in rows:
        d = dict(r)
        for k, v in list(d.items()):
            if hasattr(v, "isoformat"):
                d[k] = v.isoformat()
            elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
                try:
                    d[k] = float(v)
                except (TypeError, ValueError):
                    pass
        d["zone"] = field_to_zone.get(d["field_id"])
        out.append(d)

    return {"fields": out, "count": len(out)}


@router.get("/{field_id}")
async def get_field(field_id: str, user: dict = Depends(get_current_user)):
    """Look up a single field by zone (zone1) or DB field_id (field_001)."""
    resolved = settings.resolve_field_id(field_id)
    row = await fetch_field(resolved)
    if row is None:
        raise HTTPException(status_code=404, detail=f"field {resolved} not found")
    field_to_zone = {v: k for k, v in settings.zone_to_field_id.items()}
    row["zone"] = field_to_zone.get(row["field_id"])
    return row
