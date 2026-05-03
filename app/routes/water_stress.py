from fastapi import APIRouter, Depends, HTTPException, Query
from app.middleware.auth import get_current_user
from app.services.c2_proxy import call_c2
 
router = APIRouter(prefix="/api/water-stress", tags=["Water Stress"])
 
 
@router.get("/")
async def get_water_stress(
    field_id: str = Query(..., description="Which field zone"),
    crop_type: str = Query(..., description="e.g. tomato, spinach"),
    date: str = Query(None, description="Date (YYYY-MM-DD), defaults to today"),
    user: dict = Depends(get_current_user),
):
    """Get evapotranspiration and water stress index from C2."""
    try:
        path = f"/compute/evapotranspiration?field_id={field_id}&crop_type={crop_type}"
        if date:
            path += f"&date={date}"
        return await call_c2(path)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 water stress error: {e}")