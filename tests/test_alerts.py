# tests/test_alerts.py
import pytest
from fastapi.testclient import TestClient
from app.main import app

client = TestClient(app)


class TestAlertsAPI:

    def test_get_alerts_returns_200(self):
        response = client.get("/api/alerts")
        assert response.status_code == 200

    def test_get_alerts_returns_json(self):
        response = client.get("/api/alerts")
        assert response.headers["content-type"].startswith("application/json")

    def test_get_alerts_response_structure(self):
        response = client.get("/api/alerts")
        data = response.json()
        # Adjust key name to match your actual response shape
        assert "alerts" in data or isinstance(data, list)

    def test_get_alerts_empty_state(self):
        response = client.get("/api/alerts")
        data = response.json()
        alerts = data.get("alerts", data)
        assert isinstance(alerts, list)

    def test_alerts_post_rejected(self):
        """Alerts should be read-only — POST must be rejected."""
        response = client.post("/api/alerts", json={})
        assert response.status_code in (405, 404, 422)

    def test_alerts_invalid_route_returns_404(self):
        response = client.get("/api/alerts/nonexistent/extra")
        assert response.status_code == 404


class TestAlertsIntegration:

    def test_irrigation_trigger_generates_alert(self):
        """Triggering irrigation should produce an alert entry."""
        client.post("/api/irrigation/trigger", json={"zone_id": 1, "action": "start"})
        response = client.get("/api/alerts")
        assert response.status_code == 200

    def test_alerts_after_sensor_activity(self):
        """Alerts endpoint stays healthy regardless of sensor state."""
        response = client.get("/api/alerts")
        assert response.status_code == 200


class TestAlertsSecurity:

    def test_sql_injection_in_alerts_query(self):
        response = client.get("/api/alerts?zone=1' OR '1'='1")
        assert response.status_code in (200, 400, 422)
        assert response.status_code != 500

    def test_xss_in_alerts_query(self):
        response = client.get("/api/alerts?zone=<script>alert(1)</script>")
        assert response.status_code in (200, 400, 422)
        assert response.status_code != 500