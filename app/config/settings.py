from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    port: int = 3001
    frontend_url: str = "http://localhost:5173"
    kafka_broker: str = "localhost:9092"
    kafka_topic: str = "farm.sensors.telemetry"
    kafka_group_id: str = "c3-dashboard-group"
    c2_api_url: str = "http://localhost:8000"
    auth_mode: str = "mock"

    class Config:
        env_file = ".env"
        case_sensitive = False

#create a singleton instance of the settings
settings = Settings()

