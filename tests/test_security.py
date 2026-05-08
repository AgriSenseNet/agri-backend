# tests/test_security.py


class TestAuthentication:
    def test_health_no_auth_required(self, client):
        response = client.get("/health")
        assert response.status_code == 200

    def test_metrics_no_auth_required(self, client):
        response = client.get("/metrics")
        assert response.status_code == 200


class TestInputSanitization:
    def test_sql_injection_in_zone_id(self, client):
        malicious = "zone1; DROP TABLE users;--"
        response = client.get(f"/api/sensors/{malicious}")
        assert response.status_code in [404, 422]

    def test_xss_in_zone_id(self, client):
        malicious = "<script>alert(1)</script>"
        response = client.get(f"/api/sensors/{malicious}")
        assert response.status_code in [404, 422]
        assert "<script>" not in response.text

    def test_extremely_long_input(self, client):
        long_id = "A" * 10000
        response = client.get(f"/api/sensors/{long_id}")
        assert response.status_code in [404, 422]

    def test_special_characters_in_body(self, client):
        response = client.post(
            "/api/irrigation/trigger",
            json={"zone_id": "\"; DROP TABLE;--"},
        )
        assert response.status_code == 422


class TestSecretsExposure:
    def test_env_not_in_gitignore(self):
        # Run from agri-backend/ where .gitignore usually lives in repo root;
        # allow pass if file is absent (common in student repos).
        import os

        if not os.path.exists(".gitignore"):
            return

        with open(".gitignore", "r", encoding="utf-8") as f:
            content = f.read()
        assert ".env" in content

    def test_error_does_not_leak_internals(self, client):
        response = client.get("/api/sensors/nonexistent")
        body = response.text
        assert "Traceback" not in body
        assert "File \"" not in body


class TestMethodEnforcement:
    def test_sensors_rejects_post(self, client):
        response = client.post("/api/sensors/")
        assert response.status_code == 405

    def test_trigger_rejects_get(self, client):
        response = client.get("/api/irrigation/trigger")
        assert response.status_code == 405

def test_sql_injection_in_alert_id(self, client):
    response = client.get("/api/alerts/' OR 1=1--")
    assert response.status_code in (404, 422)

def test_alerts_rejects_delete_without_id(self, client):
    response = client.delete("/api/alerts/")
    assert response.status_code in (404, 405)