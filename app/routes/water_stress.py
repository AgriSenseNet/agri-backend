"""
Water stress / evapotranspiration route — reads the latest prediction written
by the `evap-water-stress` cron job (model_name = 'evap_water_stress').

`predicted_value` is the Water Stress Index (0-1) and `metadata.etc_mm_per_day`
holds the FAO-56 ETc value.
"""
from fastapi import APIRouter, Depends, HTTPException, Query

from app.config.settings import settings
from app.middleware.auth import get_current_user
from app.services.postgres_service import fetch_latest_prediction

router = APIRouter(prefix="/api/water-stress", tags=["Water Stress"])


@router.get("/")
async def get_water_stress(
    field_id: str = Query(..., description="Zone (zone1) or field_id (field_001)"),
    crop_type: str | None = Query(None),
    date: str | None = Query(None),
    user: dict = Depends(get_current_user),
):
    resolved = settings.resolve_field_id(field_id)
    latest = await fetch_latest_prediction(resolved, "evap_water_stress")
    if latest is None:
        raise HTTPException(status_code=404, detail=f"No water stress prediction for {resolved} yet")

    return {"field_id": resolved, "zone": field_id, "latest": latest}
