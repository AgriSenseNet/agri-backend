from fastapi import APIRouter, Depends, HTTPException, Query
# APIRouter -> lets us create grouped routes.
# Depends -> used for authentication.
# HTTPException -> used to send error responses(like 404)
# Query -> used to define and validate query parameters in GET requests. For example, in the

from app.middleware.auth import get_current_user
# Ensures only authenticated users can access this API.

from app.services.c2_proxy import call_c2
#call_c2 is just a function that forwards requests your request to another service (C2) and brings back the answer.
 
router = APIRouter(prefix="/api/growth", tags=["Growth Stage"])
#grouped routes related to growth stage classification. All routes here will start with /api/growth and in docs they appear under the tag "Growth Stage".
 
@router.get("/stage")
async def get_growth_stage(
    #Input Query Parameters:
    field_id: str = Query(..., description="Which field zone"),
    crop_type: str = Query(..., description="e.g. tomato, spinach, lettuce"),
    planting_date: str = Query(..., description="When crop was planted (YYYY-MM-DD)"),
    user: dict = Depends(get_current_user),
):
    """Get crop growth stage classification from C2's XGBoost model."""
    try:
        return await call_c2(       #forwards the request to C2 and returns the response back to the frontend. The response is expected to contain the current growth stage of the crop based on the input parameters.
            f"/classify/growth-stage?field_id={field_id}&crop_type={crop_type}&planting_date={planting_date}"
        )
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 growth stage error: {e}")