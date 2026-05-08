# Smart Agriculture Platform — Group C3 (FastAPI Backend)
# Testing Reports Deliverable (Unit • System • UAT)

**Project**: Smart Agriculture Platform (C3 Backend)  
**Date**: May 2026  
**Backend path**: `agri-backend/`  
**Frameworks/Tools**: `pytest`, `pytest-asyncio`, `pytest-cov`, `httpx`, `FastAPI TestClient`, `Locust` (load), PowerShell `curl.exe` (UAT)

---

## 1) Test Environment

- **OS**: Windows 10 (win32)  
- **Python**: 3.13.7  
- **Backend port (live/UAT)**: `3001`
- **Auth mode during automated tests**: `mock`  
  - Set in `tests/conftest.py` via env var `AUTH_MODE=mock`
- **Kafka during automated tests**: disabled  
  - Set in `tests/conftest.py` via env var `TESTING=1`
  - `app/main.py` skips Kafka startup/shutdown when `TESTING=1`

---

## 2) Test Suite Inventory (All Test Files)

### Automated (pytest)

- `tests/test_unit.py` — Unit tests (models, auth mock, aggregation, settings)
- `tests/test_integration.py` — Integration tests (route → service calls, shared in-memory state)
- `tests/test_api.py` — API endpoint validation (status codes, response formats)
- `tests/test_security.py` — Security checks (injection inputs, method enforcement, error leakage)
- `tests/test_kafka.py` — Kafka message parsing + aggregation logic (no broker needed)
- `tests/test_socket.py` — Socket.IO placeholder (skipped unless running real server)
- `tests/conftest.py` — shared fixtures (sync + async clients, env)

### Manual / Live (UAT)

- `tests/e2e_curl.ps1` — live server smoke test via `curl.exe`

### Performance (manual)

- `tests/locustfile.py` — load test user behavior profile

---

## 3) Unit Testing Report (pytest)

### 3.1 Scope
Unit tests validate individual modules in isolation:
- Auth middleware mock user behavior
- Pydantic model validation
- In-memory aggregation logic (`zone_states`)
- Timestamp conversion sanity checks
- Settings defaults and required config fields

### 3.2 Unit Test Cases Executed
From `tests/test_unit.py`:

- `TestAuthMiddleware::test_mock_mode_returns_user`
- `TestAuthMiddleware::test_mock_mode_ignores_token`
- `TestPydanticModels::test_kafka_message_valid`
- `TestPydanticModels::test_kafka_message_missing_field`
- `TestPydanticModels::test_trigger_request_valid`
- `TestPydanticModels::test_trigger_request_invalid_type`
- `TestKafkaAggregation::test_single_message_creates_zone`
- `TestKafkaAggregation::test_multiple_messages_aggregate`
- `TestKafkaAggregation::test_new_value_overwrites_old`
- `TestTimestampConversion::test_valid_timestamp`
- `TestTimestampConversion::test_zero_timestamp`
- `TestSettings::test_default_port`
- `TestSettings::test_kafka_topic`

### 3.3 Unit Test Results (Evidence)
**Status**: PASS (all unit tests passed)

Run command:

```bash
python -m pytest -v tests/test_unit.py
```

Observed in full-suite run:
- `tests/test_unit.py` — **13/13 PASSED**

---

## 4) System Testing Report (Integration + API + Security)

System testing here covers the backend as a working system (multiple components interacting):
- API contract + status codes
- Integration between routes and services
- Security protections against malformed input and method misuse
- Kafka parsing logic without external broker

### 4.1 Integration Test Cases Executed
From `tests/test_integration.py`:

- `TestC2ProxyIntegration::test_yield_route_calls_c2`
- `TestC2ProxyIntegration::test_c2_down_returns_502`
- `TestSensorIntegration::test_sensors_returns_zone_data`
- `TestSensorIntegration::test_single_zone_endpoint`
- `TestSensorIntegration::test_unknown_zone_returns_404`
- `TestIrrigationIntegration::test_toggle_irrigation`
- `TestIrrigationIntegration::test_toggle_nonexistent_zone`

**Result**: PASS (7/7)

### 4.2 API Test Cases Executed
From `tests/test_api.py`:

Health & infra:
- `TestHealthEndpoints::test_health_returns_200`
- `TestHealthEndpoints::test_metrics_returns_200`
- `TestHealthEndpoints::test_unknown_route_returns_404`
- `TestHealthEndpoints::test_root_returns_response`

Sensors API:
- `TestSensorAPI::test_get_all_sensors`
- `TestSensorAPI::test_response_is_json`

Irrigation API:
- `TestIrrigationAPI::test_get_zones`
- `TestIrrigationAPI::test_trigger_requires_body`
- `TestIrrigationAPI::test_trigger_requires_zone_id`
- `TestIrrigationAPI::test_trigger_with_valid_zone`

Weather API:
- `TestWeatherAPI::test_weather_default_coords`

Status codes:
- `TestStatusCodes::test_200_for_valid_routes`
- `TestStatusCodes::test_404_for_invalid_routes`
- `TestStatusCodes::test_422_for_bad_input`

**Result**: PASS (14/14)

### 4.3 Security Test Cases Executed
From `tests/test_security.py`:

Authentication:
- `TestAuthentication::test_health_no_auth_required`
- `TestAuthentication::test_metrics_no_auth_required`

Input sanitization:
- `TestInputSanitization::test_sql_injection_in_zone_id`
- `TestInputSanitization::test_xss_in_zone_id`
- `TestInputSanitization::test_extremely_long_input`
- `TestInputSanitization::test_special_characters_in_body`

Secrets / leakage:
- `TestSecretsExposure::test_env_not_in_gitignore`
- `TestSecretsExposure::test_error_does_not_leak_internals`

Method enforcement:
- `TestMethodEnforcement::test_sensors_rejects_post`
- `TestMethodEnforcement::test_trigger_rejects_get`

**Result**: PASS (10/10)

### 4.4 Kafka Tests Executed (No Broker Required)
From `tests/test_kafka.py`:

Parsing:
- `TestKafkaMessageParsing::test_valid_message_parses`
- `TestKafkaMessageParsing::test_invalid_json_handled`
- `TestKafkaMessageParsing::test_empty_message_handled`
- `TestKafkaMessageParsing::test_missing_zone_field`
- `TestKafkaMessageParsing::test_missing_sensor_field`
- `TestKafkaMessageParsing::test_extra_fields_ignored`

Aggregation:
- `TestZoneStateBuilding::test_zone_state_builds_incrementally`
- `TestZoneStateBuilding::test_two_zones_stay_separate`

**Result**: PASS (8/8)

### 4.5 Socket.IO Test Status
From `tests/test_socket.py`:
- `test_socketio_connect_smoke` — **SKIPPED**  
  Reason: requires running a live ASGI server and a Socket.IO client test harness.

---

## 5) UAT (User Acceptance Testing) Report — Live Server E2E Smoke

### 5.1 UAT Goal
Demonstrate that a user (or frontend) can interact with the running backend and get correct responses for core flows:
- Server reachable
- Health check works
- Sensors returns empty state without Kafka
- Irrigation zones list works
- Irrigation trigger toggles state
- Weather endpoint returns data (or fails gracefully)
- Invalid routes return 404
- Invalid inputs return 422

### 5.2 Steps Executed (Live)

Start server:

```bash
python -m uvicorn app.main:app --host 127.0.0.1 --port 3001
```

Run UAT script:

```powershell
powershell -ExecutionPolicy Bypass -File .\tests\e2e_curl.ps1
```

Stop server (example if needed):

```powershell
Stop-Process -Id <PID> -Force
```

### 5.3 UAT Evidence (Actual Output Captured)

```
=== Health Check ===
{"status":"ok"}

=== All Sensors ===
{"count":0,"zones":[]}

=== Irrigation Zones ===
{"zones":[{"id":1,"name":"Zone 1","status":"idle","moisture":35.0,"duration":15,"last_watered":"unknown"},{"id":2,"name":"Zone 2","status":"idle","moisture":40.0,"duration":15,"last_watered":"unknown"},{"id":3,"name":"Zone 3","status":"idle","moisture":30.0,"duration":15,"last_watered":"unknown"},{"id":4,"name":"Zone 4","status":"idle","moisture":45.0,"duration":15,"last_watered":"unknown"}]}

=== Toggle Irrigation ===
{"zone":{"id":1,"name":"Zone 1","status":"active","moisture":35.0,"duration":15,"last_watered":"unknown"}}

=== Weather ===
{... Open-Meteo JSON payload ...}

=== Invalid Route ===
{"detail":"Not Found"}

=== Bad POST Body ===
{"detail":[{"type":"missing","loc":["body","zone_id"],"msg":"Field required","input":{"wrong":"field"}}]}
All tests complete!
```

**UAT Result**: PASS (all smoke scenarios returned expected responses)

---

## 6) Final Automated Test Execution Summary (Full Suite)

Command:

```bash
python -m pytest -v
```

Result:
- **Total collected**: 55
- **Passed**: 54
- **Skipped**: 1 (`tests/test_socket.py`)
- **Failed**: 0

---

## 7) Coverage Report (pytest-cov)

Command:

```bash
python -m pytest --cov=app --cov-report=term
```

Result (captured):

```
Name                             Stmts   Miss  Cover
----------------------------------------------------
app\config\settings.py              13      0   100%
app\main.py                         32      7    78%
app\middleware\auth.py              10      3    70%
app\models\alert.py                 11      0   100%
app\models\irrigation.py            12      0   100%
app\models\sensor.py                18      0   100%
app\routes\alerts.py                26     15    42%
app\routes\sensors.py               13      0   100%
...
TOTAL                              350    126    64%
```

**Coverage status**: 64% total (meets “okay” range; can be improved by adding tests for the remaining routes/services).

---

## 8) Frontend + Mobile Synchronization Evidence (Web + Flutter)

### 8.1 Shared contract used
- `API_SOCKET_CONTRACT.md` (repo root): defines REST paths and Socket.IO events for all clients.

### 8.2 Web dashboard (`agri-dashboard/`) compatibility + build evidence
- **REST + realtime implemented via**: `agri-dashboard/src/context/BackendContext.jsx`
  - REST: `/api/sensors/`, `/api/irrigation/zones`, `/api/alerts`
  - Socket.IO: `sensor:snapshot`, `sensor:update`, `alert:new`, `irrigation:update`
- **Dependency added**: `socket.io-client`
- **Build command**:

```bash
cd agri-dashboard
npm install
npm run build
```

**Result**: PASS (Vite build completed successfully).

### 8.4 Live Socket.IO synchronization (backend broadcast evidence)

Executed on a fresh backend instance (port `3002`) to confirm realtime events:

- Connect Socket.IO client
- Call `POST /api/irrigation/trigger`
- Verify client receives:
  - `irrigation:update`
  - `alert:new`

Observed output:

```
EVENTS ['irrigation:update', 'alert:new']
```

### 8.3 Mobile app (`agri-mobile/`) compatibility + test evidence
- **Socket.IO client implemented**: `agri-mobile/lib/services/socket/socket_service.dart`
  - Listeners: `sensor:snapshot`, `sensor:update`, `alert:new`, `irrigation:update`
- **REST parsing fixed**:
  - Sensors: backend `{count,zones:[...]}` → provider map keyed by `zone`
  - Alerts: uses `GET /api/alerts` (rule-based alerts)
  - Irrigation: status uses `active/idle`, id uses `id`
- **Mobile tests**:

```bash
cd agri-mobile
flutter test
```

**Result**: PASS (2 tests).

---

## 9) Performance Testing (Locust) — Run Instructions (Manual)

Start backend:

```bash
python -m uvicorn app.main:app --port 3001
```

Run Locust:

```bash
locust -f tests/locustfile.py --host=http://localhost:3001
```

Collect screenshots for report (recommended settings):
- Users: 50
- Spawn rate: 5 users/sec
- Observe: median, p95 latency, failures, RPS

---

## 10) Deliverables Checklist (for submission)

- **Unit test evidence**: `pytest -v` output + section 3
- **System test evidence**: integration+API+security+kafka results + section 4
- **UAT evidence**: live run output from `tests/e2e_curl.ps1` + section 5
- **Coverage evidence**: `pytest --cov=app --cov-report=term` output + section 7
- **Performance evidence** (optional/if required): Locust screenshots + section 8


