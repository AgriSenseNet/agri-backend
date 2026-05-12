"""
Alerts and anomalies routes.

/api/alerts        — server-generated rule-based alerts (in-memory store).
/api/alerts/anomalies — ML-detected anomaly events written by the
                        `anomaly-inference` cron job (read from anomaly_events).
"""
from fastapi import APIRouter, Depends, Query

from app.config.settings import settings
from app.middleware.auth import get_current_user
from app.services.alert_service import list_alerts
from app.services.postgres_service import fetch_recent_anomalies

router = APIRouter(prefix="/api/alerts", tags=["Alerts"])


@router.get("")
@router.get("/")
async def get_alerts(
    limit: int = Query(100, ge=1, le=500),
    user: dict = Depends(get_current_user),
):
    """Get server-generated alerts (rule-based) for all clients."""
    return {"alerts": list_alerts(limit=limit)}


def _severity_from_score(score: float | None) -> str:
    if score is None:
        return "medium"
    try:
        s = float(score)
    except (TypeError, ValueError):
        return "medium"
    if s >= 0.7:
        return "high"
    if s >= 0.3:
        return "medium"
    return "low"


def _anomaly_to_alert(row: dict) -> dict:
    score = row.get("anomaly_score")
    sensor = row.get("sensor_type") or "sensor"
    field = row.get("field_id") or "?"
    atype = row.get("anomaly_type") or "anomaly"
    value = row.get("value")
    ts_iso = row.get("timestamp")
    # Convert ISO timestamp to unix milliseconds for the UI.
    try:
        from datetime import datetime
        ts_ms = int(datetime.fromisoformat(ts_iso.replace("Z", "+00:00")).timestamp() * 1000)
    except Exception:
        ts_ms = 0

    msg_parts = [f"{atype} on {sensor}"]
    if value is not None:
        msg_parts.append(f"value={value}")
    if score is not None:
        msg_parts.append(f"score={float(score):.2f}")

    return {
        "id": f"anomaly-{row.get('id')}",
        "type": atype,
        "severity": _severity_from_score(score),
        "message": " · ".join(msg_parts),
        "zone": field,
        "ts": ts_ms,
        "read": False,
        "source": row.get("model_name") or "anomaly",
        "device_id": row.get("device_id"),
        "raw_score": float(score) if score is not None else None,
    }


@router.get("/anomalies")
async def get_anomalies(
    field_id: str | None = Query(None, description="Filter by zone (zone1) or field_id (field_001)"),
    device_id: str | None = Query(None, description="Filter by device (optional)"),
    time_window_hours: int = Query(24, ge=1, le=720, description="Look-back window in hours"),
    limit: int = Query(200, ge=1, le=1000),
    user: dict = Depends(get_current_user),
):
    """ML-detected anomaly events from the past N hours."""
    resolved_field = settings.resolve_field_id(field_id) if field_id else None
    rows = await fetch_recent_anomalies(
        field_id=resolved_field,
        device_id=device_id,
        time_window_hours=time_window_hours,
        limit=limit,
    )
    alerts = [_anomaly_to_alert(r) for r in rows]
    return {"alerts": alerts, "count": len(alerts)}
