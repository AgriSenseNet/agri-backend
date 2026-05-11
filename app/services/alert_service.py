from __future__ import annotations

import time
from typing import Any, Dict, List, Optional
from uuid import uuid4

from app.models.alert import Alert
from app.services.socket_service import broadcast_alert_new

# In-memory alert store (sufficient for student project + demo)
alerts_store: List[Dict[str, Any]] = []

# Cooldown tracking: prevents alert storms when a sensor is continuously over threshold.
# Key: "zone:alert_type" → Unix ms when last alert of that type was fired.
_cooldowns: Dict[str, int] = {}
_COOLDOWN_MS = 5 * 60 * 1000   # 5 minutes between repeated alerts of the same type


def _now_ms() -> int:
    return int(time.time() * 1000)


def _is_on_cooldown(zone: str, alert_type: str) -> bool:
    key = f"{zone}:{alert_type}"
    last = _cooldowns.get(key, 0)
    return (_now_ms() - last) < _COOLDOWN_MS


def _mark_cooldown(zone: str, alert_type: str) -> None:
    _cooldowns[f"{zone}:{alert_type}"] = _now_ms()


def list_alerts(limit: int = 100) -> List[Dict[str, Any]]:
    """Return the most recent alerts (newest first)."""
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
        severity=severity,
        message=message,
        zone=zone,
        ts=ts or _now_ms(),
        read=False,
    ).model_dump()
    alerts_store.insert(0, alert)   # newest first
    await broadcast_alert_new(alert)
    return alert


# ---------------------------------------------------------------------------
# Rule definitions
# ---------------------------------------------------------------------------

_RULES = [
    # (sensor, threshold, comparator, alert_type, severity, message_template)
    ("soil_moisture",  30,   "lt", "low_moisture",    "high",   "Zone {zone} soil moisture below 30% ({value})."),
    ("temperature",    35,   "gt", "high_temperature","medium", "Zone {zone} temperature high ({value}°C)."),
    ("humidity",       90,   "gt", "high_humidity",   "low",    "Zone {zone} humidity high ({value}%)."),
    ("water_level",    10,   "lt", "low_water_level", "high",   "Zone {zone} water level critically low ({value} cm)."),
    ("pressure",       900,  "lt", "low_pressure",    "low",    "Zone {zone} atmospheric pressure low ({value} hPa)."),
]


async def evaluate_zone_rules(zone_state: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Evaluate threshold rules against the latest zone snapshot.
    Skips rules whose alert type is still within the cooldown window
    to prevent flooding the alert store with repeated identical alerts.
    """
    created: List[Dict[str, Any]] = []
    zone = zone_state.get("zone")
    if not zone:
        return created

    for sensor, threshold, comparator, alert_type, severity, template in _RULES:
        value = zone_state.get(sensor)
        if not isinstance(value, (int, float)):
            continue

        breached = (comparator == "lt" and value < threshold) or \
                   (comparator == "gt" and value > threshold)

        if not breached:
            continue

        if _is_on_cooldown(zone, alert_type):
            continue

        _mark_cooldown(zone, alert_type)
        created.append(
            await create_alert(
                type=alert_type,
                severity=severity,
                message=template.format(zone=zone, value=value),
                zone=zone,
            )
        )

    return created
