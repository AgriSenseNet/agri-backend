import httpx
from jose import jwt, JWTError
from app.config.settings import settings

_jwks_cache: dict | None = None


async def _fetch_jwks() -> dict:
    global _jwks_cache
    if _jwks_cache is None:
        url = f"{settings.keycloak_url}/realms/{settings.keycloak_realm}/protocol/openid-connect/certs"
        async with httpx.AsyncClient() as client:
            r = await client.get(url, timeout=10)
            r.raise_for_status()
            _jwks_cache = r.json()
    return _jwks_cache


async def decode_token(token: str) -> dict:
    """Validate a Keycloak-issued JWT and return its payload."""
    jwks = await _fetch_jwks()
    try:
        payload = jwt.decode(
            token,
            jwks,
            algorithms=["RS256"],
            options={"verify_aud": False},
        )
    except JWTError as exc:
        raise ValueError(f"Invalid token: {exc}") from exc
    return payload
