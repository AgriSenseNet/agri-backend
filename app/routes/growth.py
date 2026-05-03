from fastapi import APIRouter, Depends, HTTPException, Query
from app.middleware.auth import get_current_user
from app.services.c2_proxy import call_c2
 
router = APIRouter(prefix="/api/growth", tags=["Growth Stage"])
 
 
@router.get("/stage")
async def get_growth_stage(
    field_id: str = Query(..., description="Which field zone"),
    crop_type: str = Query(..., description="e.g. tomato, spinach, lettuce"),
    planting_date: str = Query(..., description="When crop was planted (YYYY-MM-DD)"),
    user: dict = Depends(get_current_user),
):
    """Get crop growth stage classification from C2's XGBoost model."""
    try:
        return await call_c2(
            f"/classify/growth-stage?field_id={field_id}&crop_type={crop_type}&planting_date={planting_date}"
        )
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 growth stage error: {e}")