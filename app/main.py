from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from app.services.socket_service import socket_app
from prometheus_fastapi_instrumentator import Instrumentator
<<<<<<< HEAD
from app.services.kafka_consumer import kafka_status, start_kafka, stop_kafka
from app.routes import alerts, analytics, devices, growth, irrigation, logs, satellite, sensors, water_stress, weather
=======
from app.services.kafka_consumer import start_kafka, stop_kafka
from app.routes import sensors, irrigation, analytics, weather, alerts, growth, water_stress, satellite, telemetry
>>>>>>> 958099d (minor changes)
import os


@asynccontextmanager
async def lifespan(app: FastAPI):
    #__Startup__
    print("starting backend")
    if os.getenv("TESTING") != "1":
        await start_kafka()
    #kafka startup will go here
    yield      #Server runs and handles requests here

    #__Shutdown__
    print("shutting down backend")
    if os.getenv("TESTING") != "1":
        await stop_kafka()
    #kafka shutdown will go here


app = FastAPI(
    title="Smart Agriculture Backend",
    description="BFF for smart agriculture system",
    version="1.0.0",
    lifespan=lifespan,
)

Instrumentator().instrument(app).expose(app, endpoint="/metrics")

app.add_middleware (
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/health")
async def health_check():
    return {"status": "ok", "kafka": kafka_status}

app.include_router(sensors.router)
app.include_router(devices.router)
app.include_router(logs.router)
app.include_router(irrigation.router)
app.include_router(analytics.router)
app.include_router(weather.router)
app.include_router(alerts.router)
app.include_router(growth.router)
app.include_router(water_stress.router)
app.include_router(satellite.router)
app.include_router(telemetry.router)

app.mount("/socket.io", socket_app)

