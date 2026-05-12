from fastapi import APIRouter, Depends, Query

from app.middleware.auth import get_current_user
from app.services.kafka_consumer import get_recent_logs


router = APIRouter(prefix="/api/logs", tags=["Logs"])


@router.get("")
@router.get("/")
async def get_logs(
    zone: str | None = Query(default=None, description="Filter recent events to a specific zone"),
    limit: int = Query(default=100, ge=1, le=500),
    user: dict = Depends(get_current_user),
):
    """Return recent log events published from the Kafka bridge."""
    events = get_recent_logs(zone=zone, limit=limit)
    return {"count": len(events), "events": events}