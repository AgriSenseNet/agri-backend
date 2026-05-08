import httpx
from app.config.settings import settings

async def call_c2(path: str, method: str = "GET", body: dict = None) -> dict:
    """
    Call C2's FastAPI server.
    path: e.g "/api/predict/yield?fieldId=1"
    mehod: "GET" or "POST"
    body: JSON body for POST requests
    """
    url = f"{settings.c2_api_url}{path}"
    
    async with httpx.AsyncClient() as client:
        if method == "GET":
            response = await client.get(url)
        else:
            response = await client.post(url, json=body)
        response.raise_for_status()
        return response.json()

