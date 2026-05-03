from fastapi import APIRouter, Depends, Query
# APIRouter -> lets us create grouped routes.
# Depends -> used for authentication.
# Query -> used to define and validate query parameters in GET requests. For example, in the

from app.middleware.auth import get_current_user
# Ensures only authenticated users can access this API.

from app.services.c2_proxy import call_c2
#call_c2 is just a function that forwards requests your request to another service (C2) and brings back the answer.
 
router = APIRouter(prefix="/api/alerts", tags=["Alerts"])
#grouped routes related to alerts. All routes here will start with /api/alerts and in docs they appear under the tag "Alerts".
 
 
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
        return await call_c2(path)              #forwards the request to C2 and returns the response back to the frontend. The response is expected to contain a list of detected anomalies based on the sensor data from the specified time window (and device if provided).
    except Exception:
        return {"anomalies": [], "message": "Anomaly service not available yet"}