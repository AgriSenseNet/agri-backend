"""Loads configuration values(ports, URLs, Kafka settings, etc.) from .env file and 
make them available eeverywhere in the application through a singleton instance of 
the Settings Class."""

from pydantic_settings import BaseSettings

class Settings(BaseSettings):       #Settings class definition using Pydantic's BaseSettings to load configuration values from .env file
    port: int = 3001                                #Default values used if .env does not override them
    frontend_url: str = "http://localhost:5173"     #Default values used if .env does not override them
    kafka_broker: str = "localhost:9092"            #Default values used if .env does not override them
    kafka_topic: str = "farm.sensors.telemetry"
    kafka_group_id: str = "c3-dashboard-group"
    c2_api_url: str = "http://localhost:8000"
    auth_mode: str = "mock"

    class Config:
        env_file = ".env"           #loads variables from .env file
        case_sensitive = False      #makes environment variable names case-insensitive. Eg: "PORT" and "port" will be treated the same. This is useful for consistency across different environments and platforms.

#singleton instance of the settings
settings = Settings()

