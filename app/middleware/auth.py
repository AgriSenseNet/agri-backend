from fastapi import HTTPException, Header
from typing import Optional
from app.config.settings import settings
from app.services.keycloak_service import decode_token

_MOCK_USER = {
    "id": "user-011",
    "name": "Test Farmer",
    "email": "farmer@smartfarm.dev",
    "role": "farmer",
}


async def get_current_user(authorization: Optional[str] = Header(None)) -> dict:
    if settings.auth_mode == "mock":
        return _MOCK_USER

    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing or invalid Authorization header")

    token = authorization.split(" ", 1)[1]

    try:
        payload = await decode_token(token)
    except ValueError as exc:
        raise HTTPException(status_code=401, detail=str(exc))

    roles: list[str] = payload.get("realm_access", {}).get("roles", [])
    if "farmer" not in roles:
        raise HTTPException(status_code=403, detail="Insufficient role")

    return {
        "id": payload.get("sub"),
        "name": payload.get("name") or payload.get("preferred_username"),
        "email": payload.get("email"),
        "role": "farmer",
    }
