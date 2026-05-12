"""
Growth stage classification route — reads the latest prediction written by
the `growth-stage` cron job (model_name = 'crop_growth_stage').
"""
from fastapi import APIRouter, Depends, HTTPException, Query

from app.config.settings import settings
from app.middleware.auth import get_current_user
from app.services.postgres_service import fetch_latest_prediction

router = APIRouter(prefix="/api/growth", tags=["Growth Stage"])


@router.get("/stage")
async def get_growth_stage(
    field_id: str = Query(..., description="Zone (zone1) or field_id (field_001)"),
    crop_type: str | None = Query(None, description="Optional — kept for backwards compatibility"),
    planting_date: str | None = Query(None, description="Optional — kept for backwards compatibility"),
    user: dict = Depends(get_current_user),
):
    """Return the latest crop growth stage classification for a field."""
    resolved = settings.resolve_field_id(field_id)
    latest = await fetch_latest_prediction(resolved, "crop_growth_stage")
    if latest is None:
        raise HTTPException(status_code=404, detail=f"No growth stage prediction for {resolved} yet")

    response: dict = {"field_id": resolved, "zone": field_id, "latest": latest}
    if crop_type:
        response["requested_crop_type"] = crop_type
    if planting_date:
        response["requested_planting_date"] = planting_date
    return response
