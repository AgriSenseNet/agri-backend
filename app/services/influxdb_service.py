"""
InfluxDB service — sensor_data bucket, measurement: iot_sensor_reading
Schema (confirmed):
  tags  : zone (zone1|zone2), sensor (humidity|lux|pressure|rainfall|
           soil_moisture|soil_temperature|temperature|water_level), unit
  field : value  (float)
"""
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
from app.config.settings import settings


def _client() -> InfluxDBClientAsync:
    return InfluxDBClientAsync(
        url=settings.influxdb_url,
        token=settings.influxdb_token,
        org=settings.influxdb_org,
    )


async def get_latest_by_zone() -> dict:
    """
    Returns the most recent value for every sensor, grouped by zone.
    Shape: { "zone1": { "soil_moisture": 25.7, "humidity": 67.7, ... }, "zone2": {...} }

    Each sensor tag has a different last() timestamp so pivot can't collapse them —
    we group by (zone, sensor) and aggregate in Python instead.
    """
    flux = f'''
from(bucket: "{settings.influxdb_bucket}")
  |> range(start: -7d)
  |> filter(fn: (r) => r._measurement == "iot_sensor_reading")
  |> group(columns: ["zone", "sensor"])
  |> last()
'''
    try:
        async with _client() as client:
            tables = await client.query_api().query(flux, org=settings.influxdb_org)
            result = {}
            for table in tables:
                for record in table.records:
                    zone   = record.values.get("zone")
                    sensor = record.values.get("sensor")
                    value  = record.get_value()
                    if zone and sensor and value is not None:
                        result.setdefault(zone, {})[sensor] = value
            return result
    except Exception as e:
        return {"error": str(e)}


async def get_zone_history(zone: str, sensor: str, start: str, stop: str) -> list:
    """
    Time-series for one sensor in one zone between two RFC3339 timestamps.
    Aggregated to 1-hour means.
    Shape: [{ "time": "<iso>", "value": 42.3 }, ...]
    """
    flux = f'''
from(bucket: "{settings.influxdb_bucket}")
  |> range(start: {start}, stop: {stop})
  |> filter(fn: (r) => r._measurement == "iot_sensor_reading")
  |> filter(fn: (r) => r["zone"] == "{zone}")
  |> filter(fn: (r) => r["sensor"] == "{sensor}")
  |> aggregateWindow(every: 1h, fn: mean, createEmpty: false)
  |> yield(name: "mean")
'''
    try:
        async with _client() as client:
            tables = await client.query_api().query(flux, org=settings.influxdb_org)
            points = []
            for table in tables:
                for record in table.records:
                    points.append({
                        "time": record.get_time().isoformat(),
                        "value": record.get_value(),
                    })
            return sorted(points, key=lambda p: p["time"])
    except Exception as e:
        return [{"error": str(e)}]


async def ping() -> dict:
    """Ping InfluxDB — returns ok:true and org info, or ok:false with error."""
    try:
        async with _client() as client:
            ok = await client.ping()
            return {"ok": ok}
    except Exception as e:
        return {"ok": False, "error": str(e)}
