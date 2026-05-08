# setting up real-time communication between your backend and frontend using WebSockets
 
import socketio
 
sio = socketio.AsyncServer(
    async_mode="asgi",          #create a socket.io server instance.
    # Allow web + mobile clients in dev. Production should restrict this.
    cors_allowed_origins="*",
)
socket_app = socketio.ASGIApp(sio)  #Wrap the server with ASGI server


 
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


async def broadcast_alert_new(alert: dict):
    """Broadcast a newly created alert to all clients."""
    await sio.emit("alert:new", alert)


async def broadcast_irrigation_update(payload: dict):
    """Broadcast irrigation zone updates to all clients."""
    await sio.emit("irrigation:update", payload)