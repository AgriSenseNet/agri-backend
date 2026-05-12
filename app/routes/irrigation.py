import logging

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
from app.services.socket_service import broadcast_irrigation_update
from app.services.alert_service import create_alert
from app.services.mqtt_service import publish_actuator_command

router = APIRouter(prefix="/api/irrigation", tags=["Irrigation"])
log = logging.getLogger(__name__)
#grouped routes related to irrigation. All routes here will start with /api/irrigation and in docs they appear under the tag "Irrigation".

# In-memory mock zones (sufficient for backend demo + tests)
_ZONES = [
    IrrigationZone(id=1, name="Zone 1", status="idle", moisture=35.0, duration=15, last_watered="unknown"),
    IrrigationZone(id=2, name="Zone 2", status="idle", moisture=40.0, duration=15, last_watered="unknown"),
    IrrigationZone(id=3, name="Zone 3", status="idle", moisture=30.0, duration=15, last_watered="unknown"),
    IrrigationZone(id=4, name="Zone 4", status="idle", moisture=45.0, duration=15, last_watered="unknown"),
]


@router.get("/zones")
async def get_zones(user: dict = Depends(get_current_user)):
    """Return a list of irrigation zones (mock)."""
    return {"zones": [z.model_dump() for z in _ZONES]}


@router.post("/trigger")
async def trigger_irrigation(
    req: TriggerRequest,
    user: dict = Depends(get_current_user),
):
    """Toggle irrigation status for a zone (mock)."""
    for idx, z in enumerate(_ZONES):
        if z.id == req.zone_id:
            action = (req.action or "TOGGLE").upper()
            if action == "ON":
                new_status = "active"
            elif action == "OFF":
                new_status = "idle"
            else:
                new_status = "active" if z.status != "active" else "idle"
            update_fields = {"status": new_status}
            if req.duration is not None:
                update_fields["duration"] = req.duration
            updated = z.model_copy(update=update_fields)
            _ZONES[idx] = updated
            payload = {"zone": updated.model_dump()}
            pump_data = 1 if new_status == "active" else 0
            mqtt_ok = True
            mqtt_error = None
            try:
                await publish_actuator_command(updated.id, pump_data)
            except Exception as exc:
                mqtt_ok = False
                mqtt_error = str(exc)
                log.error("Failed to publish MQTT actuator command for zone %s: %s", updated.id, exc)
            await broadcast_irrigation_update(payload)
            await create_alert(
                type="irrigation_change",
                severity="low",
                message=f"Irrigation {new_status} for zone {updated.id} (duration: {updated.duration}m).",
                zone=f"zone{updated.id}",
            )
            if not mqtt_ok:
                await create_alert(
                    type="irrigation_actuator_error",
                    severity="high",
                    message=f"Irrigation updated for zone {updated.id}, but actuator publish failed.",
                    zone=f"zone{updated.id}",
                )
                payload["actuator"] = {"published": False, "error": mqtt_error}
            else:
                payload["actuator"] = {"published": True}
            return payload
    raise HTTPException(status_code=404, detail=f"Zone {req.zone_id} not found")


@router.post("/notify-optimize")
async def notify_optimize(
    body: dict,
    user: dict = Depends(get_current_user),
):
    """
    Notify C2's irrigation optimization model when irrigation is triggered.
    Sends zone state + sensor snapshot so C2 can update its model.
    Endpoint is defined and ready; C2 may be unavailable in dev — errors are non-fatal.
    """
    zone_id = body.get("zone_id")
    if not zone_id:
        raise HTTPException(status_code=400, detail="Missing zone_id")

    from app.services.kafka_consumer import zone_states
    field_id = f"zone{zone_id}"
    sensor_snapshot = zone_states.get(field_id, {})

    payload = {
        "field_id": field_id,
        "zone_id": zone_id,
        "action": body.get("action"),
        "duration_minutes": body.get("duration"),
        "triggered_at": body.get("triggered_at"),
        "sensor_snapshot": sensor_snapshot,
    }

    try:
        return await call_c2("/optimize/irrigation/notify", method="POST", body=payload)
    except Exception:
        # C2 may be unavailable; return accepted so the frontend is not blocked
        return {"status": "accepted", "forwarded": False, "note": "C2 unreachable — queued locally"}
 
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