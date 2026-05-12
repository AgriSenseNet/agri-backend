# tests/test_integration.py

import pytest
from unittest.mock import patch


class TestC2ProxyIntegration:
    """Verify routes call `call_c2` and handle failures."""

    @pytest.mark.asyncio
    @patch("app.routes.analytics.call_c2")
    async def test_yield_route_calls_c2(self, mock_c2, async_client):
        mock_c2.return_value = {
            "predicted_yield_kg_per_ha": 3200,
            "confidence_interval": [2800, 3600],
            "model_version": "v1.2",
        }
        response = await async_client.get(
            "/api/analytics/yield?field_id=zone1&crop_type=tomato"
        )
        assert response.status_code == 200
        data = response.json()
        assert data["predicted_yield_kg_per_ha"] == 3200
        mock_c2.assert_called_once()

    @pytest.mark.asyncio
    @patch("app.routes.analytics.call_c2")
    async def test_c2_down_returns_502(self, mock_c2, async_client):
        mock_c2.side_effect = Exception("Connection refused")
        response = await async_client.get(
            "/api/analytics/yield?field_id=zone1&crop_type=tomato"
        )
        assert response.status_code == 502


class TestSensorIntegration:
    @pytest.mark.asyncio
    async def test_sensors_returns_zone_data(self, async_client):
        from app.services.kafka_consumer import zone_states

        zone_states.clear()
        zone_states["zone1"] = {"zone": "zone1", "soil_moisture": 42, "temperature": 24.5}

        response = await async_client.get("/api/sensors/")
        assert response.status_code == 200
        data = response.json()
        assert data["count"] == 1
        assert data["zones"][0]["soil_moisture"] == 42

    @pytest.mark.asyncio
    async def test_single_zone_endpoint(self, async_client):
        from app.services.kafka_consumer import zone_states

        zone_states.clear()
        zone_states["zone1"] = {"zone": "zone1", "humidity": 55}

        response = await async_client.get("/api/sensors/zone1")
        assert response.status_code == 200
        assert response.json()["humidity"] == 55

    @pytest.mark.asyncio
    async def test_unknown_zone_returns_404(self, async_client):
        from app.services.kafka_consumer import zone_states

        zone_states.clear()

        response = await async_client.get("/api/sensors/zone999")
        assert response.status_code == 404


class TestIrrigationIntegration:
    @pytest.mark.asyncio
    @patch("app.routes.irrigation.publish_actuator_command")
    async def test_toggle_irrigation(self, mock_publish, async_client):
        response = await async_client.post("/api/irrigation/trigger", json={"zone_id": 1})
        assert response.status_code == 200
        zone = response.json()["zone"]
        assert zone["status"] in ["active", "idle"]
        mock_publish.assert_called_once()

    @pytest.mark.asyncio
    @patch("app.routes.irrigation.publish_actuator_command")
    async def test_toggle_irrigation_when_mqtt_fails(self, mock_publish, async_client):
        mock_publish.side_effect = Exception("Broker unavailable")
        response = await async_client.post("/api/irrigation/trigger", json={"zone_id": 1})
        assert response.status_code == 200
        payload = response.json()
        assert payload["actuator"]["published"] is False
        assert "error" in payload["actuator"]

    @pytest.mark.asyncio
    async def test_toggle_nonexistent_zone(self, async_client):
        response = await async_client.post(
            "/api/irrigation/trigger",
            json={"zone_id": 9999},
        )
        assert response.status_code == 404


class TestAlertsIntegration:
    def test_trigger_irrigation_creates_alert(self, client):
        # Trigger should create an irrigation alert in the in-memory alert store
        client.post("/api/irrigation/trigger", json={"zone_id": 1})
        resp = client.get("/api/alerts")
        assert resp.status_code == 200
        alerts = resp.json()["alerts"]
        assert isinstance(alerts, list)
        assert any(a.get("type") == "irrigation_change" for a in alerts)

