from fastapi import APIRouter, Depends, HTTPException, Query
from app.middleware.auth import get_current_user
from app.services.c2_proxy import call_c2

router = APIRouter(prefix="/api/analytics", tags=["Analytics"])

# app/routes/analytics.py — replace the yield endpoint
@router.get("/yield")
async def get_yield_prediction(
    field_id: str = Query(..., description="Which field zone"),
    crop_type: str = Query(..., description="Vegetable type e.g. tomato, spinach"),
    date_range: str = Query(None, description="Forecast window e.g. 2026-05-01:2026-06-01"),
    user: dict = Depends(get_current_user),
):
    """Get crop yield prediction from C2's LSTM + XGBoost model."""
    try:
        path = f"/predict/yield?field_id={field_id}&crop_type={crop_type}"
        if date_range:
            path += f"&date_range={date_range}"
        return await call_c2(path)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 yield error: {e}")


# app/routes/analytics.py — replace the soil endpoint
@router.get("/soil-forecast")
async def get_soil_forecast(
    field_id: str = Query(..., description="Which field zone"),
    horizon_hours: int = Query(24, description="Forecast horizon: 24, 48, or 72"),
    user: dict = Depends(get_current_user),
):
    """Get soil moisture forecast from C2's LSTM + ARIMA model."""
    try:
        return await call_c2(
            f"/forecast/soil-moisture?field_id={field_id}&horizon_hours={horizon_hours}"
        )
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 soil forecast error: {e}")