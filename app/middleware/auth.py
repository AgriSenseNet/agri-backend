from fastapi import Depends, HTTPException, Header
from typing import Optional
from app.config.settings import settings

MOCK_USER = {
    "id": "user-011",
    "name": "Test Farmer",
    "email": "farmer@smartfarm.dev",
    "role": "farmer"
}

async def get_current_user(authorization: Optional[str] = Header(None))-> dict:
    """Returns the current user. Mock mode skips all checks"""
    if settings.auth_mode =="mock":
        return MOCK_USER

    if not authorization:
        raise HTTPException(status_code=401, detail="Missing Authorization header")
    
    #TODO: Validate keycloak JWT here when C4 is ready
    raise HTTPException(status_code=501, detail="Keycloak not implemented yet")

