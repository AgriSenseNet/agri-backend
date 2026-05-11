# tests/test_kafka.py

import json
import pytest
from pydantic import ValidationError
from app.models.sensor import KafkaMessage
from app.services.kafka_consumer import _update_state, zone_states, zone_history


# ---------------------------------------------------------------------------
# KafkaMessage Pydantic validation
# ---------------------------------------------------------------------------

class TestKafkaMessageParsing:
    def test_valid_message_parses(self):
        raw = '{"zone":"zone1","sensor":"soil_moisture","value":42,"unit":"%","ts":1746172800000}'
        data = json.loads(raw)
        msg = KafkaMessage(**data)
        assert msg.zone == "zone1"
        assert msg.value == 42.0

    def test_invalid_json_handled(self):
        raw = b"this is not json"
        # _update_state must not raise
        assert _update_state(raw) is None

    def test_empty_message_handled(self):
        assert _update_state(b"") is None

    def test_missing_zone_rejected(self):
        with pytest.raises(ValidationError):
            KafkaMessage(sensor="temp", value=24, unit="C", ts=123)

    def test_missing_sensor_rejected(self):
        with pytest.raises(ValidationError):
            KafkaMessage(zone="zone1", value=24, unit="C", ts=123)

    def test_empty_zone_rejected(self):
        with pytest.raises(ValidationError):
            KafkaMessage(zone="  ", sensor="temp", value=24, unit="C", ts=123)

    def test_extra_fields_ignored(self):
        raw = '{"zone":"zone1","sensor":"temp","value":24,"unit":"C","ts":123,"extra":"data"}'
        data = json.loads(raw)
        msg = KafkaMessage(**data)
        assert msg.zone == "zone1"
        assert not hasattr(msg, "extra")

    def test_value_coerced_to_float(self):
        msg = KafkaMessage(zone="z1", sensor="temp", value=24, unit="C", ts=123)
        assert isinstance(msg.value, float)

    def test_missing_unit_rejected(self):
        with pytest.raises(ValidationError):
            KafkaMessage(zone="zone1", sensor="temp", value=24, ts=123)


# ---------------------------------------------------------------------------
# _process_message updates zone_states and zone_history
# ---------------------------------------------------------------------------

class TestProcessMessage:
    def setup_method(self):
        zone_states.clear()
        zone_history.clear()

    def _make(self, zone, sensor, value, unit="%", ts=1000000):
        return json.dumps({"zone": zone, "sensor": sensor, "value": value, "unit": unit, "ts": ts}).encode()

    def test_creates_zone_entry(self):
        _update_state(self._make("zone1", "soil_moisture", 42))
        assert "zone1" in zone_states
        assert zone_states["zone1"]["soil_moisture"] == 42.0

    def test_stores_unit(self):
        _update_state(self._make("zone1", "temperature", 25, unit="°C"))
        assert zone_states["zone1"]["units"]["temperature"] == "°C"

    def test_last_updated_ts_stored(self):
        _update_state(self._make("zone1", "humidity", 60, ts=1746172800000))
        assert zone_states["zone1"]["last_updated_ts"] == 1746172800000

    def test_last_updated_is_iso(self):
        _update_state(self._make("zone1", "humidity", 60, ts=1746172800000))
        ts_str = zone_states["zone1"]["last_updated"]
        assert "T" in ts_str and ("Z" in ts_str or "+" in ts_str)

    def test_history_appended(self):
        _update_state(self._make("zone1", "soil_moisture", 42, ts=1000))
        _update_state(self._make("zone1", "soil_moisture", 45, ts=2000))
        hist = zone_history["zone1"]["soil_moisture"]
        assert len(hist) == 2
        assert hist[0]["value"] == 42.0
        assert hist[1]["value"] == 45.0

    def test_history_stores_unit_and_ts(self):
        _update_state(self._make("zone1", "pressure", 1013, unit="hPa", ts=5000))
        reading = zone_history["zone1"]["pressure"][0]
        assert reading == {"value": 1013.0, "unit": "hPa", "ts": 5000}

    def test_two_zones_stay_separate(self):
        _update_state(self._make("zone1", "temp", 24))
        _update_state(self._make("zone2", "temp", 30))
        assert zone_states["zone1"]["temp"] == 24.0
        assert zone_states["zone2"]["temp"] == 30.0

    def test_returns_zone_name_on_success(self):
        result = _update_state(self._make("zone1", "soil_moisture", 42))
        assert result == "zone1"

    def test_returns_none_on_bad_json(self):
        assert _update_state(b"bad json") is None


# ---------------------------------------------------------------------------
# Zone state builds incrementally across messages
# ---------------------------------------------------------------------------

class TestZoneStateBuilding:
    def setup_method(self):
        zone_states.clear()
        zone_history.clear()

    def _make(self, zone, sensor, value, unit="%", ts=1000):
        return json.dumps({"zone": zone, "sensor": sensor, "value": value, "unit": unit, "ts": ts}).encode()

    def test_zone_state_builds_incrementally(self):
        _update_state(self._make("zone1", "soil_moisture", 42))
        _update_state(self._make("zone1", "temperature", 24.5, unit="°C"))
        _update_state(self._make("zone1", "humidity", 55))
        assert zone_states["zone1"]["soil_moisture"] == 42.0
        assert zone_states["zone1"]["temperature"] == 24.5
        assert zone_states["zone1"]["humidity"] == 55.0

    def test_later_message_overwrites_earlier(self):
        _update_state(self._make("zone1", "soil_moisture", 42, ts=1000))
        _update_state(self._make("zone1", "soil_moisture", 55, ts=2000))
        assert zone_states["zone1"]["soil_moisture"] == 55.0

    def test_history_caps_at_30(self):
        for i in range(35):
            _update_state(self._make("zone1", "soil_moisture", float(i), ts=i))
        hist = zone_history["zone1"]["soil_moisture"]
        assert len(hist) == 30
        # Oldest five readings should have been evicted
        assert hist[0]["value"] == 5.0
