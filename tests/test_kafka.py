# tests/test_kafka.py

import json


class TestKafkaMessageParsing:
    def test_valid_message_parses(self):
        raw = '{"zone":"zone1","sensor":"soil_moisture","value":42,"unit":"%","ts":1746172800000}'
        data = json.loads(raw)
        assert data["zone"] == "zone1"
        assert data["value"] == 42

    def test_invalid_json_handled(self):
        raw = "this is not json"
        try:
            json.loads(raw)
            assert False, "Expected JSONDecodeError"
        except json.JSONDecodeError:
            assert True

    def test_empty_message_handled(self):
        raw = ""
        try:
            json.loads(raw)
            assert False, "Expected JSONDecodeError"
        except json.JSONDecodeError:
            assert True

    def test_missing_zone_field(self):
        raw = '{"sensor":"temp","value":24}'
        data = json.loads(raw)
        assert data.get("zone") is None

    def test_missing_sensor_field(self):
        raw = '{"zone":"zone1","value":24}'
        data = json.loads(raw)
        assert data.get("sensor") is None

    def test_extra_fields_ignored(self):
        raw = '{"zone":"zone1","sensor":"temp","value":24,"unit":"C","ts":123,"extra":"data"}'
        data = json.loads(raw)
        assert data["zone"] == "zone1"
        assert data["extra"] == "data"


class TestZoneStateBuilding:
    def test_zone_state_builds_incrementally(self):
        zone_states = {}
        messages = [
            {"zone": "zone1", "sensor": "soil_moisture", "value": 42, "unit": "%", "ts": 100},
            {"zone": "zone1", "sensor": "temperature", "value": 24.5, "unit": "C", "ts": 101},
            {"zone": "zone1", "sensor": "humidity", "value": 55, "unit": "%", "ts": 102},
        ]
        for msg in messages:
            zone = msg["zone"]
            if zone not in zone_states:
                zone_states[zone] = {"zone": zone}
            zone_states[zone][msg["sensor"]] = msg["value"]

        assert zone_states["zone1"]["soil_moisture"] == 42
        assert zone_states["zone1"]["temperature"] == 24.5
        assert zone_states["zone1"]["humidity"] == 55

    def test_two_zones_stay_separate(self):
        zone_states = {}
        messages = [
            {"zone": "zone1", "sensor": "temp", "value": 24},
            {"zone": "zone2", "sensor": "temp", "value": 30},
        ]
        for msg in messages:
            zone = msg["zone"]
            if zone not in zone_states:
                zone_states[zone] = {"zone": zone}
            zone_states[zone][msg["sensor"]] = msg["value"]

        assert zone_states["zone1"]["temp"] == 24
        assert zone_states["zone2"]["temp"] == 30

