"""
Analytics routes — crop yield predictions and soil moisture forecasts.

Both endpoints used to proxy a downstream C2 service. They now read directly
from the `predictions` table that the inference cron jobs in the cluster
populate (model_name = 'crop_yield' and 'moisture_forecast').
"""
from fastapi import APIRouter, Depends, HTTPException, Query

from app.config.settings import settings
from app.middleware.auth import get_current_user
from app.services.postgres_service import (
    fetch_forecast_horizons,
    fetch_latest_prediction,
    fetch_recent_predictions,
)

router = APIRouter(prefix="/api/analytics", tags=["Analytics"])


@router.get("/yield")
async def get_yield_prediction(
    field_id: str = Query(..., description="Zone (zone1) or field_id (field_001)"),
    crop_type: str | None = Query(None, description="Optional override — yield model already knows the field's crop"),
    history: int = Query(0, ge=0, le=50, description="If > 0, also return the last N predictions"),
    user: dict = Depends(get_current_user),
):
    resolved = settings.resolve_field_id(field_id)
    latest = await fetch_latest_prediction(resolved, "crop_yield")
    if latest is None:
        raise HTTPException(status_code=404, detail=f"No yield prediction for {resolved} yet")

    response: dict = {"field_id": resolved, "zone": field_id, "latest": latest}
    if crop_type:
        response["requested_crop_type"] = crop_type
    if history:
        response["history"] = await fetch_recent_predictions(resolved, "crop_yield", history)
    return response


@router.get("/soil-forecast")
async def get_soil_forecast(
    field_id: str = Query(..., description="Zone (zone1) or field_id (field_001)"),
    horizon_hours: int | None = Query(
        None,
        description="If set (24/48/72) return just that horizon. Otherwise return all three.",
    ),
    user: dict = Depends(get_current_user),
):
    resolved = settings.resolve_field_id(field_id)
    horizons = await fetch_forecast_horizons(resolved)
    if not horizons:
        raise HTTPException(status_code=404, detail=f"No moisture forecast for {resolved} yet")

    if horizon_hours is not None:
        key = str(horizon_hours)
        if key not in horizons:
            raise HTTPException(status_code=404, detail=f"No {horizon_hours}h forecast for {resolved}")
        return {"field_id": resolved, "zone": field_id, "horizon_hours": horizon_hours, "forecast": horizons[key]}

    return {"field_id": resolved, "zone": field_id, "horizons": horizons}
