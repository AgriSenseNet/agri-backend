# Run: powershell -ExecutionPolicy Bypass -File .\tests\e2e_curl.ps1

$base = "http://localhost:3001"

Write-Host "=== Health Check ==="
curl.exe -s "$base/health"
Write-Host "`n"

Write-Host "=== All Sensors ==="
curl.exe -s "$base/api/sensors/"
Write-Host "`n"

Write-Host "=== Irrigation Zones ==="
curl.exe -s "$base/api/irrigation/zones"
Write-Host "`n"

Write-Host "=== Toggle Irrigation ==="
curl.exe -s -X POST "$base/api/irrigation/trigger" -H "Content-Type: application/json" -d '{\"zone_id\": 1}'
Write-Host "`n"

Write-Host "=== Weather ==="
curl.exe -s "$base/api/weather/forecast"
Write-Host "`n"

Write-Host "=== Invalid Route ==="
curl.exe -s "$base/api/nonexistent"
Write-Host "`n"

Write-Host "=== Bad POST Body ==="
curl.exe -s -X POST "$base/api/irrigation/trigger" -H "Content-Type: application/json" -d '{\"wrong\": \"field\"}'
Write-Host "`nAll tests complete!"

