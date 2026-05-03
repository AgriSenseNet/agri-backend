from fastapi import APIRouter, Depends, HTTPException, Query
# APIRouter -> lets us create grouped routes.
# Depends -> used for authentication.
# HTTPException -> used to send error responses(like 404)
# Query -> used to define and validate query parameters in GET requests. For example, in the get_yield_prediction endpoint, we use Query to specify that field_id and crop_type are required query parameters, while date_range is optional.

from app.middleware.auth import get_current_user
# Ensures only authenticated users can access this API.

from app.services.c2_proxy import call_c2
#call_c2 is just a function that forwards requests your request to another service (C2) and brings back the answer.


router = APIRouter(prefix="/api/analytics", tags=["Analytics"])
#grouped routes related to analytics. All routes here will start with /api/analytics and in docs they appear under the tag "Analytics".

@router.get("/yield")
async def get_yield_prediction(
    #Input Query Parameters:
    field_id: str = Query(..., description="Which field zone"),
    crop_type: str = Query(..., description="Vegetable type e.g. tomato, spinach"),
    date_range: str = Query(None, description="Forecast window e.g. 2026-05-01:2026-06-01"),
    user: dict = Depends(get_current_user),
):
    """Get crop yield prediction from C2's LSTM + XGBoost model."""
    try:
        path = f"/predict/yield?field_id={field_id}&crop_type={crop_type}"  #builds a request URL for C2.
        if date_range:
            path += f"&date_range={date_range}"
        return await call_c2(path)          #forwards the request to C2 and returns the response back to the frontend.
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 yield error: {e}")


@router.get("/soil-forecast")
async def get_soil_forecast(
    #Input Query Parameters:
    field_id: str = Query(..., description="Which field zone"),
    horizon_hours: int = Query(24, description="Forecast horizon: 24, 48, or 72"),
    user: dict = Depends(get_current_user),
):
    """Get soil moisture forecast from C2's LSTM + ARIMA model."""
    try:
        return await call_c2(               
            f"/forecast/soil-moisture?field_id={field_id}&horizon_hours={horizon_hours}"
        )
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"C2 soil forecast error: {e}")