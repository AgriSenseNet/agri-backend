# FastAPI route layer for sensor data.

from fastapi import APIRouter, Depends, HTTPException   
# APIRouter -> lets us create grouped routes.
# Depends -> used for authentication.
# HTTPException -> used to send error responses(like 404)

from app.middleware.auth import get_current_user
# Ensures only authenticated users can access sensor data.

from app.services.kafka_consumer import zone_states
# zone states is a dictionary that holds the current live sensor data, updated continuously by Kafka consumer. Acts like a temporary database in memory.


router = APIRouter(prefix="/api/sensors", tags=["Sensors"])     #grouped routes related to sensors. All routes here will start with /api/sensors and in docs they appear under the tag "Sensors".
 
 
@router.get("/")
async def get_all_sensors(user: dict = Depends(get_current_user)): #Before running this function, FastAPI checks if user is logged in. If not, request is denied.
    """Return all zones with their latest aggregated readings."""
    zones = list(zone_states.values())                              #store zone_states in a list called zones. Each item in this list is a dictionary representing the current state of one zone, with all its sensor values.
    return {"count": len(zones), "zones": zones}
#this endpoint (GET /api/sensors/) returns a list of all zones with their latest sensor values.# It uses the zone_states dictionary to get the current state of all zones. The get_current_user dependency ensures that only authenticated users can access this data. If there are no zones, it will return an empty list with count 0. 
 
@router.get("/{zone_id}")
async def get_zone(zone_id: str, user: dict = Depends(get_current_user)):
    """Return aggregated readings for one zone."""
    if zone_id not in zone_states:
        raise HTTPException(status_code=404, detail=f"Zone {zone_id} not found")
    return zone_states[zone_id]
#this endpoint (GET /api/sensors/{zone_id}) returns the latest sensor values for a specific zone identified by zone_id. It checks if the requested zone exists in the zone_states dictionary. If it does, it returns the current state of that zone. If not, it raises a 404 HTTPException indicating that the zone was not found. The get_current_user dependency ensures that only authenticated users can access this data.