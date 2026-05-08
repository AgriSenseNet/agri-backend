from __future__ import annotations

from typing import Any, Dict, List, Optional
from uuid import uuid4
import time

from app.models.alert import Alert
from app.services.socket_service import broadcast_alert_new

# In-memory alert store (sufficient for student project + demo)
alerts_store: List[Dict[str, Any]] = []


def _now_ms() -> int:
    return int(time.time() * 1000)


def list_alerts(limit: int = 100) -> List[Dict[str, Any]]:
    return alerts_store[:limit]


async def create_alert(
    *,
    type: str,
    severity: str,
    message: str,
    zone: Optional[str] = None,
    ts: Optional[int] = None,
) -> Dict[str, Any]:
    alert = Alert(
        id=str(uuid4()),
        type=type,
        severity=severity,  # validated by pydantic model
        message=message,
        zone=zone,
        ts=ts or _now_ms(),
        read=False,
    ).model_dump()
    alerts_store.insert(0, alert)
    await broadcast_alert_new(alert)
    return alert


async def evaluate_zone_rules(zone_state: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Very small rule engine to generate alerts from sensor updates.
    This keeps logic server-side so both web+mobile receive identical alerts.
    """
    created: List[Dict[str, Any]] = []
    zone = zone_state.get("zone")

    soil = zone_state.get("soil_moisture")
    if isinstance(soil, (int, float)) and soil < 30:
        created.append(
            await create_alert(
                type="low_moisture",
                severity="high",
                message=f"Zone {zone} soil moisture below 30% ({soil}).",
                zone=zone,
            )
        )

    temp = zone_state.get("temperature")
    if isinstance(temp, (int, float)) and temp > 35:
        created.append(
            await create_alert(
                type="high_temperature",
                severity="medium",
                message=f"Zone {zone} temperature high ({temp}°C).",
                zone=zone,
            )
        )

    humidity = zone_state.get("humidity")
    if isinstance(humidity, (int, float)) and humidity > 90:
        created.append(
            await create_alert(
                type="high_humidity",
                severity="low",
                message=f"Zone {zone} humidity high ({humidity}%).",
                zone=zone,
            )
        )

    return created

