from fastapi import APIRouter, Depends, HTTPException, Query
from app.middleware.auth import get_current_user
from app.services.c2_proxy import call_c2
 
router = APIRouter(prefix="/api/satellite", tags=["Satellite"])
 
 
@router.get("/ndvi")
async def get_ndvi(
    field_id: str = Query(None, description="Filter by field zone (optional)"),
    user: dict = Depends(get_current_user),
):
    """Get NDVI satellite data from C2's Sentinel-2 pipeline."""
    try:
        path = "/satellite/ndvi"
        if field_id:
            path += f"?field_id={field_id}"
        return await call_c2(path)
    except Exception:
        return {"ndvi_map": None, "message": "Satellite data not available yet"}