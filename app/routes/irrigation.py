from fastapi import APIRouter, Depends, HTTPException
# APIRouter -> lets us create grouped routes.
# Depends -> used for authentication.
# HTTPException -> used to send error responses(like 404)

from app.middleware.auth import get_current_user
# Ensures only authenticated users can access this API.

from app.models.irrigation import IrrigationZone, TriggerRequest
# Data models for irrigation zones and trigger requests.(Not Used in this file yet. Will be used in future when we implement the endpoint to toggle irrigation on/off.)

from app.services.c2_proxy import call_c2
#call_c2 is just a function that forwards requests your request to another service (C2) and brings back the answer.

router = APIRouter(prefix="/api/irrigation", tags=["Irrigation"])
#grouped routes related to irrigation. All routes here will start with /api/irrigation and in docs they appear under the tag "Irrigation".
 
@router.post("/recommendation")
async def get_recommendation(
    body: dict,                 #Raw JSON request from frontend.
    user: dict = Depends(get_current_user),     #Ensures user is authenticated.
):
    """
    Get AI irrigation recommendation from C2.
    C2 needs current sensor readings sent in the body.
    """
    field_id = body.get("field_id")         #field_id is the only required parameter. C2 needs it to know which field's data to look at when making the recommendation.
    forecast_hours = body.get("forecast_window_hours", 24)  #forecast_window_hours is optional. It tells C2 how many hours into the future it should consider when making the recommendation. If not provided, it defaults to 24 hours.
 
    if not field_id:                        #validation: if field_id is missing, we cannot proceed with the request because C2 needs it to generate a recommendation. So we return a 400 Bad Request error.
        raise HTTPException(status_code=400, detail="Missing field_id")
 
    # Grab current sensor data from the Kafka consumer's zone_states
    from app.services.kafka_consumer import zone_states
    snapshot = zone_states.get(field_id, {})
    # Pull latest sensor data from Kafka consumer's zone_states dictionary.

    try:                #Call AI service (C2)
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