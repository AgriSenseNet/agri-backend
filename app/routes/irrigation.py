from fastapi import APIRouter, Depends, HTTPException
from app.middleware.auth import get_current_user
from app.models.irrigation import IrrigationZone, TriggerRequest
from app.services.c2_proxy import call_c2

router = APIRouter(prefix="/api/irrigation", tags=["Irrigation"])
# app/routes/irrigation.py — replace the recommendation endpoint
 
@router.post("/recommendation")
async def get_recommendation(
    body: dict,
    user: dict = Depends(get_current_user),
):
    """
    Get AI irrigation recommendation from C2.
    C2 needs current sensor readings sent in the body.
    """
    field_id = body.get("field_id")
    forecast_hours = body.get("forecast_window_hours", 24)
 
    if not field_id:
        raise HTTPException(status_code=400, detail="Missing field_id")
 
    # Grab current sensor data from the Kafka consumer's zone_states
    from app.services.kafka_consumer import zone_states
    snapshot = zone_states.get(field_id, {})
 
    try:
        return await call_c2(
            "/optimize/irrigation",
            method="POST",
            body={
                "field_id": field_id,
                "current_sensor_snapshot": snapshot,
                "forecast_window_hours": forecast_hours,
            },
        )
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 irrigation error: {e}")