# tests/conftest.py
 
import pytest
from httpx import AsyncClient, ASGITransport
from app.main import app
 
 
@pytest.fixture
def client():
    """
    A test client that calls your FastAPI app directly
    (no real HTTP server needed).
    """
    from fastapi.testclient import TestClient
    # Force mock auth for all tests
    import os
    os.environ["AUTH_MODE"] = "mock"
    return TestClient(app)
 
 
@pytest.fixture
async def async_client():
    """Async version of the test client for async tests."""
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
 
 
@pytest.fixture
def mock_zone_data():
    """Sample zone data matching C1's Kafka message format."""
    return {
        "zone": "zone1",
        "sensor": "soil_moisture",
        "value": 42.5,
        "unit": "%",
        "ts": 1746172800000,
    }
 
 
@pytest.fixture
def mock_token():
    """A fake JWT token for testing auth (when in mock mode, any string works)."""
    return "Bearer fake-test-token-12345"
