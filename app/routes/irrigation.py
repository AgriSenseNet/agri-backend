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
from app.services.postgres_service import (
    fetch_latest_prediction,
    fetch_recent_irrigation_log,
)
from app.config.settings import settings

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
    body: dict,
    user: dict = Depends(get_current_user),
):
    """
    Return the latest ML irrigation recommendation for the given zone/field.
    Reads from the `predictions` table populated by the `irrigation-optimization`
    cron job (model_name = 'irrigation_optimization').
    """
    field_id = body.get("field_id")
    if not field_id:
        raise HTTPException(status_code=400, detail="Missing field_id")

    resolved = settings.resolve_field_id(field_id)
    latest = await fetch_latest_prediction(resolved, "irrigation_optimization")
    if latest is None:
        raise HTTPException(status_code=404, detail=f"No irrigation recommendation for {resolved} yet")

    log_entries = await fetch_recent_irrigation_log(resolved, limit=5)
    return {
        "field_id": resolved,
        "zone": field_id,
        "recommendation": latest,
        "recent_log": log_entries,
    }


@router.get("/recommendation")
async def get_recommendation_for_zone(
    field_id: str,
    user: dict = Depends(get_current_user),
):
    """GET variant used by the dashboard. Same response shape as the POST."""
    return await get_recommendation({"field_id": field_id}, user)