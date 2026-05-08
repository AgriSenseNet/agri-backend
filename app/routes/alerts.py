from fastapi import APIRouter, Depends, Query
# APIRouter -> lets us create grouped routes.
# Depends -> used for authentication.
# Query -> used to define and validate query parameters in GET requests. For example, in the

from app.middleware.auth import get_current_user
# Ensures only authenticated users can access this API.

from app.services.c2_proxy import call_c2
#call_c2 is just a function that forwards requests your request to another service (C2) and brings back the answer.
from app.services.alert_service import list_alerts
 
router = APIRouter(prefix="/api/alerts", tags=["Alerts"])
#grouped routes related to alerts. All routes here will start with /api/alerts and in docs they appear under the tag "Alerts".
 
 
@router.get("")
@router.get("/")
async def get_alerts(
    limit: int = Query(100, ge=1, le=500),
    user: dict = Depends(get_current_user),
):
    """Get server-generated alerts (rule-based) for all clients."""
    return {"alerts": list_alerts(limit=limit)}


@router.get("/anomalies")
async def get_anomalies( 
    #Input Query Parameters:
    device_id: str = Query(None, description="Filter by device (optional)"),
    time_window_hours: int = Query(24, description="Look-back window in hours"),
    user: dict = Depends(get_current_user),
):
    """Get sensor anomaly detections from C2's Isolation Forest + Autoencoder model."""
    try:
        path = f"/anomalies/sensors?time_window_hours={time_window_hours}"      #builds a request URL for C2. It includes the time_window_hours parameter, which tells C2 how far back in time to look for anomalies. If device_id is provided, it adds that to the query parameters to filter anomalies for a specific device.
        if device_id:
            path += f"&device_id={device_id}"
        data = await call_c2(path)

        anomalies = data.get("anomalies") if isinstance(data, dict) else None
        if not isinstance(anomalies, list):
            anomalies = []

        alerts = []
        for a in anomalies:
            if isinstance(a, dict):
                alerts.append(
                    {
                        "id": a.get("id") or a.get("anomaly_id") or "anomaly",
                        "type": a.get("type") or "anomaly",
                        "severity": a.get("severity") or "medium",
                        "message": a.get("message") or "Anomaly detected",
                        "zone": a.get("zone") or a.get("device_id"),
                        "ts": a.get("ts") or a.get("timestamp") or 0,
                        "read": False,
                    }
                )
        return {"alerts": alerts}
    except Exception:
        return {"alerts": [], "message": "Anomaly service not available yet"}