# app/routes/alerts.py
 
from fastapi import APIRouter, Depends, Query
from app.middleware.auth import get_current_user
from app.services.c2_proxy import call_c2
 
router = APIRouter(prefix="/api/alerts", tags=["Alerts"])
 
 
@router.get("/anomalies")
async def get_anomalies(
    device_id: str = Query(None, description="Filter by device (optional)"),
    time_window_hours: int = Query(24, description="Look-back window in hours"),
    user: dict = Depends(get_current_user),
):
    """Get sensor anomaly detections from C2's Isolation Forest + Autoencoder model."""
    try:
        path = f"/anomalies/sensors?time_window_hours={time_window_hours}"
        if device_id:
            path += f"&device_id={device_id}"
        return await call_c2(path)
    except Exception:
        return {"anomalies": [], "message": "Anomaly service not available yet"}