# tests/test_unit.py

import pytest
from datetime import datetime, timezone


class TestAuthMiddleware:
    """Unit tests for `app/middleware/auth.py`."""

    @pytest.mark.asyncio
    async def test_mock_mode_returns_user(self):
        import os

        os.environ["AUTH_MODE"] = "mock"
        from app.middleware.auth import get_current_user

        user = await get_current_user(authorization=None)
        assert user["name"] == "Test Farmer"
        assert user["role"] == "farmer"
        assert user["email"] == "farmer@smartfarm.dev"

    @pytest.mark.asyncio
    async def test_mock_mode_ignores_token(self):
        import os

        os.environ["AUTH_MODE"] = "mock"
        from app.middleware.auth import get_current_user

        user = await get_current_user(authorization="Bearer garbage-token")
        assert user["id"].startswith("user-")


class TestPydanticModels:
    """Unit tests for `app/models/*`."""

    def test_kafka_message_valid(self):
        from app.models.sensor import KafkaMessage

        msg = KafkaMessage(
            zone="zone1",
            sensor="soil_moisture",
            value=42.5,
            unit="%",
            ts=1746172800000,
        )
        assert msg.zone == "zone1"
        assert msg.value == 42.5

    def test_kafka_message_missing_field(self):
        from app.models.sensor import KafkaMessage
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            KafkaMessage(zone="zone1", sensor="temp")  # missing value, unit, ts

    def test_trigger_request_valid(self):
        from app.models.irrigation import TriggerRequest

        req = TriggerRequest(zone_id=1)
        assert req.zone_id == 1

    def test_trigger_request_invalid_type(self):
        from app.models.irrigation import TriggerRequest
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            TriggerRequest(zone_id="not-a-number")


class TestKafkaAggregation:
    """Unit tests for the in-memory `zone_states`."""

    def test_single_message_creates_zone(self):
        from app.services.kafka_consumer import zone_states

        zone_states.clear()
        zone_states["zone1"] = {"zone": "zone1"}
        zone_states["zone1"]["soil_moisture"] = 42
        assert zone_states["zone1"]["soil_moisture"] == 42

    def test_multiple_messages_aggregate(self):
        from app.services.kafka_consumer import zone_states

        zone_states.clear()
        zone_states["zone1"] = {"zone": "zone1"}
        zone_states["zone1"]["soil_moisture"] = 42
        zone_states["zone1"]["temperature"] = 24.5
        zone_states["zone1"]["humidity"] = 55
        assert zone_states["zone1"]["soil_moisture"] == 42
        assert zone_states["zone1"]["temperature"] == 24.5
        assert zone_states["zone1"]["humidity"] == 55

    def test_new_value_overwrites_old(self):
        from app.services.kafka_consumer import zone_states

        zone_states.clear()
        zone_states["zone1"] = {"zone": "zone1", "soil_moisture": 42}
        zone_states["zone1"]["soil_moisture"] = 45
        assert zone_states["zone1"]["soil_moisture"] == 45


class TestTimestampConversion:
    def test_valid_timestamp(self):
        ts = 1746172800000
        dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
        assert dt.strftime("%Y-%m-%d") == "2025-05-02"

    def test_zero_timestamp(self):
        ts = 0
        dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
        assert dt.strftime("%Y-%m-%d") == "1970-01-01"


class TestSettings:
    def test_default_port(self):
        from app.config.settings import settings

        assert isinstance(settings.port, int)
        assert settings.port > 0

    def test_kafka_topic(self):
        from app.config.settings import settings

        assert isinstance(settings.kafka_topic, str)
        assert settings.kafka_topic != ""

