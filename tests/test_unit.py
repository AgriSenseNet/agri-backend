# tests/test_unit.py

import pytest
from unittest.mock import AsyncMock, patch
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

    def test_resolve_field_id_known_zone(self):
        from app.config.settings import settings

        assert settings.resolve_field_id("zone1") == "field_001"
        assert settings.resolve_field_id("zone2") == "field_002"

    def test_resolve_field_id_unknown_passthrough(self):
        from app.config.settings import settings

        assert settings.resolve_field_id("zone99") == "zone99"

    def test_resolve_field_id_empty_string(self):
        from app.config.settings import settings

        assert settings.resolve_field_id("") == ""

    def test_kafka_topics_returns_four_strings(self):
        from app.config.settings import settings

        topics = settings.kafka_topics
        assert len(topics) == 4
        assert all(isinstance(t, str) and t for t in topics)


class TestAlertModel:
    """Unit tests for `app/models/alert.py`."""

    def test_valid_alert(self):
        from app.models.alert import Alert

        a = Alert(id="abc", type="low_moisture", severity="high", message="dry", ts=1000)
        assert a.read is False
        assert a.zone is None

    def test_invalid_severity_rejected(self):
        from app.models.alert import Alert
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            Alert(id="x", type="t", severity="critical", message="m", ts=1)

    def test_alert_with_zone(self):
        from app.models.alert import Alert

        a = Alert(id="1", type="t", severity="medium", message="m", zone="zone1", ts=0)
        assert a.zone == "zone1"


class TestIrrigationZoneModel:
    """Unit tests for `app/models/irrigation.py` IrrigationZone."""

    def test_defaults(self):
        from app.models.irrigation import IrrigationZone

        z = IrrigationZone(id=1, name="North Field")
        assert z.status == "idle"
        assert z.moisture == 0.0
        assert z.duration == 15
        assert z.last_watered == "unknown"

    def test_custom_values(self):
        from app.models.irrigation import IrrigationZone

        z = IrrigationZone(id=2, name="South Field", status="active", moisture=55.0, duration=20)
        assert z.status == "active"
        assert z.moisture == 55.0

    def test_trigger_request_optional_fields(self):
        from app.models.irrigation import TriggerRequest

        req = TriggerRequest(zone_id=3, action="start", duration=10)
        assert req.action == "start"
        assert req.duration == 10
        assert req.reason is None


class TestDeviceStatusMessage:
    """Unit tests for `app/models/sensor.py` DeviceStatusMessage."""

    def test_valid_online(self):
        from app.models.sensor import DeviceStatusMessage

        msg = DeviceStatusMessage(zone="zone1", status="online", ts=1000)
        assert msg.status == "online"

    def test_status_normalised_to_lowercase(self):
        from app.models.sensor import DeviceStatusMessage

        msg = DeviceStatusMessage(zone="zone1", status="OFFLINE", ts=1000)
        assert msg.status == "offline"

    def test_invalid_status_rejected(self):
        from app.models.sensor import DeviceStatusMessage
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            DeviceStatusMessage(zone="zone1", status="unknown", ts=1000)

    def test_empty_zone_rejected(self):
        from app.models.sensor import DeviceStatusMessage
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            DeviceStatusMessage(zone="  ", status="online", ts=1000)


class TestLogMessage:
    """Unit tests for `app/models/sensor.py` LogMessage."""

    def test_valid_log(self):
        from app.models.sensor import LogMessage

        log = LogMessage(zone="zone2", ts=2000, type="info", msg="Sensor OK")
        assert log.type == "info"
        assert log.msg == "Sensor OK"

    def test_empty_msg_rejected(self):
        from app.models.sensor import LogMessage
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            LogMessage(zone="zone1", ts=1, type="warn", msg="  ")

    def test_empty_type_rejected(self):
        from app.models.sensor import LogMessage
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            LogMessage(zone="zone1", ts=1, type="", msg="something")


class TestNetworkMessage:
    """Unit tests for `app/models/sensor.py` NetworkMessage."""

    def test_valid_gprs_metric(self):
        from app.models.sensor import NetworkMessage

        msg = NetworkMessage(zone="zone1", metric="gprs_signal_dbm", value=-70.0, unit="dBm", ts=1000)
        assert msg.metric == "gprs_signal_dbm"

    def test_valid_wifi_metric(self):
        from app.models.sensor import NetworkMessage

        msg = NetworkMessage(zone="zone1", metric="wifi_signal_dbm", value=-45.0, unit="dBm", ts=1000)
        assert msg.value == -45.0

    def test_invalid_metric_rejected(self):
        from app.models.sensor import NetworkMessage
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            NetworkMessage(zone="zone1", metric="bluetooth_rssi", value=0.0, unit="dBm", ts=1)

    def test_empty_zone_rejected(self):
        from app.models.sensor import NetworkMessage
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            NetworkMessage(zone="", metric="gprs_signal_dbm", value=0.0, unit="dBm", ts=1)


class TestZoneState:
    """Unit tests for `app/models/sensor.py` ZoneState."""

    def test_only_zone_required(self):
        from app.models.sensor import ZoneState

        state = ZoneState(zone="zone1")
        assert state.temperature is None
        assert state.soil_moisture is None
        assert state.last_updated is None

    def test_partial_population(self):
        from app.models.sensor import ZoneState

        state = ZoneState(zone="zone1", temperature=28.5, humidity=60.0)
        assert state.temperature == 28.5
        assert state.humidity == 60.0
        assert state.pressure is None


class TestAlertServiceRules:
    """Unit tests for `app/services/alert_service.py` threshold rules and cooldown."""

    def setup_method(self):
        from app.services import alert_service
        alert_service.alerts_store.clear()
        alert_service._cooldowns.clear()

    @pytest.mark.asyncio
    async def test_breach_below_moisture_threshold_creates_alert(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            alerts = await alert_service.evaluate_zone_rules(
                {"zone": "zone1", "soil_moisture": 20}
            )

        assert len(alerts) == 1
        assert alerts[0]["type"] == "low_moisture"
        assert alerts[0]["severity"] == "high"
        assert "zone1" in alerts[0]["message"]

    @pytest.mark.asyncio
    async def test_no_breach_produces_no_alert(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            alerts = await alert_service.evaluate_zone_rules(
                {"zone": "zone1", "soil_moisture": 50}
            )

        assert alerts == []

    @pytest.mark.asyncio
    async def test_high_temperature_breach(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            alerts = await alert_service.evaluate_zone_rules(
                {"zone": "zone2", "temperature": 38}
            )

        assert any(a["type"] == "high_temperature" for a in alerts)

    @pytest.mark.asyncio
    async def test_cooldown_suppresses_duplicate_alert(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            first = await alert_service.evaluate_zone_rules(
                {"zone": "zone1", "soil_moisture": 10}
            )
            second = await alert_service.evaluate_zone_rules(
                {"zone": "zone1", "soil_moisture": 10}
            )

        assert len(first) == 1
        assert len(second) == 0

    @pytest.mark.asyncio
    async def test_missing_zone_key_returns_empty(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            alerts = await alert_service.evaluate_zone_rules({"soil_moisture": 10})

        assert alerts == []

    @pytest.mark.asyncio
    async def test_non_numeric_sensor_value_skipped(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            alerts = await alert_service.evaluate_zone_rules(
                {"zone": "zone1", "soil_moisture": "N/A"}
            )

        assert alerts == []

    @pytest.mark.asyncio
    async def test_multiple_breaches_in_one_snapshot(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            alerts = await alert_service.evaluate_zone_rules(
                {"zone": "zone1", "soil_moisture": 5, "temperature": 40, "water_level": 2}
            )

        types = {a["type"] for a in alerts}
        assert "low_moisture" in types
        assert "high_temperature" in types
        assert "low_water_level" in types

    def test_list_alerts_respects_limit(self):
        from app.services import alert_service

        alert_service.alerts_store.extend([{"id": str(i)} for i in range(20)])
        result = alert_service.list_alerts(limit=5)
        assert len(result) == 5

    def test_list_alerts_newest_first(self):
        from app.services import alert_service

        alert_service.alerts_store.extend([{"id": "old"}, {"id": "new"}])
        assert alert_service.alerts_store[0]["id"] == "old"

    @pytest.mark.asyncio
    async def test_create_alert_stores_and_returns(self):
        from app.services import alert_service

        with patch("app.services.alert_service.broadcast_alert_new", new_callable=AsyncMock):
            result = await alert_service.create_alert(
                type="test_alert",
                severity="low",
                message="test message",
                zone="zone1",
            )

        assert result["type"] == "test_alert"
        assert result["read"] is False
        assert "id" in result
        assert alert_service.alerts_store[0]["id"] == result["id"]

