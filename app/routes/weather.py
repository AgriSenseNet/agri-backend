
 
from fastapi import APIRouter, Depends, HTTPException
import httpx
from app.middleware.auth import get_current_user
 
router = APIRouter(prefix="/api/weather", tags=["Weather"])
 
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"   #Free weather API
 
 
@router.get("/forecast")
async def get_forecast(
    lat: float = 50.48,         #default coordinates for a farm in Germany. In a real app, you would get these from the frontend based on the farm location.
    lon: float = 8.27,
    user: dict = Depends(get_current_user),
):
    """
    Get weather forecast directly from Open-Meteo (free, no API key).
    C2 does not expose weather — they consume it internally.
    """
    try:
        async with httpx.AsyncClient() as client:       #This is used to send HTTP requests (like a browser)
            response = await client.get(OPEN_METEO_URL, params={
                "latitude": lat,
                "longitude": lon,
                "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,uv_index_max",
                "forecast_days": 5,
                "timezone": "auto",
            })
            response.raise_for_status()
            return response.json()
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Open-Meteo error: {e}")