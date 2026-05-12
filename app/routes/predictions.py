"""
Unified ML predictions endpoint — reads from the `predictions` and
`anomaly_events` tables populated by the inference cron jobs.

The dashboard page uses /api/predictions/snapshot to render the AI Insights /
Recommendations / Forecast / Alerts tiles in a single round-trip.
"""
from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from app.config.settings import settings
from app.middleware.auth import get_current_user
from app.services.postgres_service import (
    fetch_forecast_horizons,
    fetch_latest_prediction,
    fetch_recent_anomalies,
    fetch_recent_irrigation_log,
    ping,
)

router = APIRouter(prefix="/api/predictions", tags=["Predictions"])


@router.get("/health")
async def predictions_health(user: dict = Depends(get_current_user)):
    """Confirm PostgreSQL connectivity for the predictions store."""
    return await ping()


@router.get("/snapshot")
async def get_snapshot(
    field_id: str = Query("zone1", description="Frontend zone (e.g. zone1) or DB field_id (field_001)."),
    user: dict = Depends(get_current_user),
):
    """
    One-shot bundle of the latest ML outputs for a single field, intended for the
    dashboard tiles. Each entry is null if no prediction has been written yet —
    the UI should treat missing values as 'no data' rather than as zero.
    """
    resolved = settings.resolve_field_id(field_id)

    yield_pred       = await fetch_latest_prediction(resolved, "crop_yield")
    growth_pred      = await fetch_latest_prediction(resolved, "crop_growth_stage")
    irrigation_pred  = await fetch_latest_prediction(resolved, "irrigation_optimization")
    evap_pred        = await fetch_latest_prediction(resolved, "evap_water_stress")
    moisture_horizons = await fetch_forecast_horizons(resolved)
    irrigation_log   = await fetch_recent_irrigation_log(resolved, limit=5)
    anomalies        = await fetch_recent_anomalies(
        field_id=resolved, time_window_hours=24, limit=20
    )

    return {
        "field_id": resolved,
        "zone": field_id,
        "yield":             yield_pred,
        "growth_stage":      growth_pred,
        "irrigation":        irrigation_pred,
        "water_stress":      evap_pred,
        "moisture_forecast": moisture_horizons,
        "irrigation_log":    irrigation_log,
        "anomalies":         anomalies,
    }
