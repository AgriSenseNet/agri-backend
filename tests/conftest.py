# tests/conftest.py

import os
import sys
from pathlib import Path

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

# Ensure `agri-backend/` is on sys.path so `import app.*` works when pytest runs
BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))


@pytest.fixture(scope="session", autouse=True)
def _test_env():
    """
    Global test environment:
    - Disable Kafka startup via app lifespan
    - Force mock auth (Settings reads env vars)
    """
    os.environ.setdefault("TESTING", "1")
    os.environ.setdefault("AUTH_MODE", "mock")
    yield


@pytest.fixture
def client():
    """Sync test client that calls the FastAPI app directly."""
    from fastapi.testclient import TestClient
    from app.main import app

    return TestClient(app)


@pytest_asyncio.fixture
async def async_client():
    """Async test client for async route tests."""
    from app.main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest.fixture
def mock_zone_data():
    """Sample zone data matching the Kafka message format."""
    return {
        "zone": "zone1",
        "sensor": "soil_moisture",
        "value": 42.5,
        "unit": "%",
        "ts": 1746172800000,
    }


@pytest.fixture
def mock_token():
    """Fake JWT header value (mock auth ignores it)."""
    return "Bearer fake-test-token-12345"
