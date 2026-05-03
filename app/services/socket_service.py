# app/services/socket_service.py
 
import socketio
 
sio = socketio.AsyncServer(
    async_mode="asgi",
    cors_allowed_origins=["http://localhost:5173"],
)
socket_app = socketio.ASGIApp(sio)
 
 
@sio.event
async def connect(sid, environ):
    print(f"[Socket.IO] Client connected: {sid}")
    # Send all current zone states on connect
    from app.services.kafka_consumer import zone_states
    if zone_states:
        await sio.emit("sensor:snapshot", zone_states, to=sid)
 
 
@sio.event
async def disconnect(sid):
    print(f"[Socket.IO] Client disconnected: {sid}")
 
 
async def broadcast_sensor_update(zone_data: dict):
    """Send an updated zone state to ALL connected clients."""
    await sio.emit("sensor:update", zone_data)