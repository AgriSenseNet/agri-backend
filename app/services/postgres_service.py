"""
PostgreSQL service — reads ML predictions and anomaly events written by the
inference cron jobs in the cluster.

Tables consumed:
  - predictions     (model_name, field_id, predicted_for, predicted_value,
                     predicted_label, confidence, metadata jsonb, created_at)
  - anomaly_events  (field_id, device_id, timestamp, sensor_type, anomaly_score,
                     anomaly_type, value, model_name)
  - fields          (field_id, crop_type, planting_date, soil_ph, ...)
  - irrigation_log  (field_id, timestamp, water_volume_mm, triggered_by)
  - daily_features  (rainfall_api, et0_nasa, soil_moisture_mean, ...)

A single asyncpg pool is lazily created on first query and reused for the
lifetime of the FastAPI process. Failures are logged and surfaced as empty
results so the UI can still render when Postgres is unavailable.
"""
from __future__ import annotations

import json
import logging
from typing import Any, Optional

import asyncpg

from app.config.settings import settings

log = logging.getLogger(__name__)

_pool: asyncpg.Pool | None = None


async def get_pool() -> asyncpg.Pool:
    """Lazily build a singleton asyncpg pool. Caller is responsible for handling errors."""
    global _pool
    if _pool is not None:
        return _pool
    _pool = await asyncpg.create_pool(
        host=settings.postgres_host,
        port=settings.postgres_port,
        database=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        min_size=settings.postgres_min_pool_size,
        max_size=settings.postgres_max_pool_size,
        command_timeout=10,
    )
    log.info("[postgres] pool ready — %s:%s/%s",
             settings.postgres_host, settings.postgres_port, settings.postgres_db)
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def _decode_json(value: Any) -> Any:
    """asyncpg returns jsonb as a string by default — parse it so downstream code
    can treat metadata as a dict."""
    if value is None or isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return value


def _row_to_prediction(row: asyncpg.Record | None) -> dict[str, Any] | None:
    if row is None:
        return None
    d = dict(row)
    if "metadata" in d:
        d["metadata"] = _decode_json(d["metadata"])
    # Convert decimals/datetimes to JSON-safe primitives.
    for k, v in list(d.items()):
        if hasattr(v, "isoformat"):
            d[k] = v.isoformat()
        elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
            try:
                d[k] = float(v)
            except (TypeError, ValueError):
                pass
    return d


async def fetch_latest_prediction(field_id: str, model_name: str) -> dict[str, Any] | None:
    """Return the most recent prediction row for (field_id, model_name), or None."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT id, model_name, field_id, created_at, predicted_for,
                       predicted_value, predicted_label, confidence, metadata
                FROM predictions
                WHERE field_id = $1 AND model_name = $2
                ORDER BY created_at DESC
                LIMIT 1
                """,
                field_id, model_name,
            )
            return _row_to_prediction(row)
    except Exception as exc:
        log.error("[postgres] fetch_latest_prediction(%s,%s) failed: %s",
                  field_id, model_name, exc)
        return None


async def fetch_recent_predictions(
    field_id: str, model_name: str, limit: int = 10
) -> list[dict[str, Any]]:
    """Return the N most recent predictions for one model on one field, newest first."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, model_name, field_id, created_at, predicted_for,
                       predicted_value, predicted_label, confidence, metadata
                FROM predictions
                WHERE field_id = $1 AND model_name = $2
                ORDER BY created_at DESC
                LIMIT $3
                """,
                field_id, model_name, limit,
            )
            return [_row_to_prediction(r) for r in rows]
    except Exception as exc:
        log.error("[postgres] fetch_recent_predictions(%s,%s) failed: %s",
                  field_id, model_name, exc)
        return []


async def fetch_forecast_horizons(field_id: str) -> dict[str, dict[str, Any]]:
    """For moisture_forecast: return the latest row per horizon_hours (24/48/72)
    in one query. Returns {'24': {...}, '48': {...}, '72': {...}}."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT ON (metadata->>'horizon_hours')
                       id, created_at, predicted_for, predicted_value, metadata
                FROM predictions
                WHERE field_id = $1
                  AND model_name = 'moisture_forecast'
                  AND metadata ? 'horizon_hours'
                ORDER BY metadata->>'horizon_hours', created_at DESC
                """,
                field_id,
            )
    except Exception as exc:
        log.error("[postgres] fetch_forecast_horizons(%s) failed: %s", field_id, exc)
        return {}

    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        decoded = _row_to_prediction(r)
        if not decoded:
            continue
        horizon = str((decoded.get("metadata") or {}).get("horizon_hours") or "")
        if horizon:
            out[horizon] = decoded
    return out


async def fetch_recent_anomalies(
    field_id: Optional[str] = None,
    device_id: Optional[str] = None,
    time_window_hours: int = 24,
    limit: int = 200,
) -> list[dict[str, Any]]:
    """Anomaly events from the last N hours, newest first."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            clauses = ["timestamp > NOW() - ($1 || ' hours')::interval"]
            params: list[Any] = [str(time_window_hours)]
            if field_id:
                params.append(field_id)
                clauses.append(f"field_id = ${len(params)}")
            if device_id:
                params.append(device_id)
                clauses.append(f"device_id = ${len(params)}")
            params.append(limit)
            sql = f"""
                SELECT id, field_id, device_id, timestamp, sensor_type,
                       anomaly_score, anomaly_type, value, model_name
                FROM anomaly_events
                WHERE {' AND '.join(clauses)}
                ORDER BY timestamp DESC
                LIMIT ${len(params)}
            """
            rows = await conn.fetch(sql, *params)
    except Exception as exc:
        log.error("[postgres] fetch_recent_anomalies failed: %s", exc)
        return []

    out: list[dict[str, Any]] = []
    for r in rows:
        d = dict(r)
        for k, v in list(d.items()):
            if hasattr(v, "isoformat"):
                d[k] = v.isoformat()
            elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
                try:
                    d[k] = float(v)
                except (TypeError, ValueError):
                    pass
        out.append(d)
    return out


async def fetch_field(field_id: str) -> dict[str, Any] | None:
    """Look up field metadata."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT field_id, crop_type, planting_date, lat, lon, soil_ph,
                       field_capacity_vwc
                FROM fields
                WHERE field_id = $1
                """,
                field_id,
            )
            if row is None:
                return None
            d = dict(row)
            for k, v in list(d.items()):
                if hasattr(v, "isoformat"):
                    d[k] = v.isoformat()
                elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
                    try:
                        d[k] = float(v)
                    except (TypeError, ValueError):
                        pass
            return d
    except Exception as exc:
        log.error("[postgres] fetch_field(%s) failed: %s", field_id, exc)
        return None


async def fetch_recent_irrigation_log(field_id: str, limit: int = 10) -> list[dict[str, Any]]:
    """Most recent irrigation_log entries written by the irrigation cron job."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, field_id, timestamp, water_volume_mm, triggered_by
                FROM irrigation_log
                WHERE field_id = $1
                ORDER BY timestamp DESC
                LIMIT $2
                """,
                field_id, limit,
            )
    except Exception as exc:
        log.error("[postgres] fetch_recent_irrigation_log(%s) failed: %s", field_id, exc)
        return []

    out: list[dict[str, Any]] = []
    for r in rows:
        d = dict(r)
        for k, v in list(d.items()):
            if hasattr(v, "isoformat"):
                d[k] = v.isoformat()
            elif hasattr(v, "__float__") and not isinstance(v, (int, float, bool)):
                try:
                    d[k] = float(v)
                except (TypeError, ValueError):
                    pass
        out.append(d)
    return out


async def ping() -> dict[str, Any]:
    """Health probe — returns {'ok': bool, 'error': str?}."""
    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            val = await conn.fetchval("SELECT 1")
            return {"ok": val == 1}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}
