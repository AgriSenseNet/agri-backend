# tests/test_api.py


class TestHealthEndpoints:
    def test_health_returns_200(self, client):
        response = client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"

    def test_metrics_returns_200(self, client):
        response = client.get("/metrics")
        assert response.status_code == 200
        assert "http" in response.text.lower()

    def test_unknown_route_returns_404(self, client):
        response = client.get("/api/nonexistent")
        assert response.status_code == 404

    def test_root_returns_response(self, client):
        response = client.get("/")
        assert response.status_code in [200, 404]


class TestSensorAPI:
    def test_get_all_sensors(self, client):
        response = client.get("/api/sensors/")
        assert response.status_code == 200
        data = response.json()
        assert "count" in data
        assert "zones" in data
        assert isinstance(data["zones"], list)

    def test_response_is_json(self, client):
        response = client.get("/api/sensors/")
        assert response.headers["content-type"].startswith("application/json")


class TestIrrigationAPI:
    def test_get_zones(self, client):
        response = client.get("/api/irrigation/zones")
        assert response.status_code == 200
        payload = response.json()
        assert "zones" in payload
        assert len(payload["zones"]) > 0

    def test_trigger_requires_body(self, client):
        response = client.post("/api/irrigation/trigger")
        assert response.status_code == 422

    def test_trigger_requires_zone_id(self, client):
        response = client.post("/api/irrigation/trigger", json={})
        assert response.status_code == 422

    def test_trigger_with_valid_zone(self, client):
        response = client.post("/api/irrigation/trigger", json={"zone_id": 1})
        assert response.status_code == 200
        assert "zone" in response.json()


class TestWeatherAPI:
    def test_weather_default_coords(self, client):
        response = client.get("/api/weather/forecast")
        assert response.status_code in [200, 502]


class TestAlertsAPI:
    def test_get_alerts_returns_list(self, client):
        response = client.get("/api/alerts")
        assert response.status_code == 200
        data = response.json()
        assert "alerts" in data
        assert isinstance(data["alerts"], list)


class TestStatusCodes:
    def test_200_for_valid_routes(self, client):
        for path in ["/health", "/api/sensors/", "/api/irrigation/zones"]:
            assert client.get(path).status_code == 200

    def test_404_for_invalid_routes(self, client):
        for path in ["/fake", "/api/fake", "/api/sensors/doesnotexist/extra"]:
            assert client.get(path).status_code in [404, 405]

    def test_422_for_bad_input(self, client):
        response = client.post("/api/irrigation/trigger", json={"wrong_field": 1})
        assert response.status_code == 422

class TestAlertAPI:
    def test_get_all_alerts_returns_200(self, client):
        response = client.get("/api/alerts")
        assert response.status_code == 200

    def test_get_all_alerts_is_json(self, client):
        response = client.get("/api/alerts")
        assert response.headers["content-type"].startswith("application/json")

    def test_get_all_alerts_has_list(self, client):
        response = client.get("/api/alerts")
        data = response.json()
        assert isinstance(data, list) or "alerts" in data

    def test_unknown_alert_returns_404(self, client):
        response = client.get("/api/alerts/nonexistent_id_99999")
        assert response.status_code == 404

    def test_alerts_rejects_post_without_body(self, client):
        response = client.post("/api/alerts", json={})
        assert response.status_code in (422, 405)  # unprocessable or not allowed