import os
from functools import lru_cache
from pydantic import BaseModel

class Settings(BaseModel):
    mongo_url: str = os.getenv("MONGO_URL", "mongodb://mongo:27017")
    mongo_db: str = os.getenv("MONGO_DB", "jobs")
    rabbit_url: str = os.getenv("RABBIT_URL", "amqp://guest:guest@rabbitmq:5672/%2F")

    api_port: int = int(os.getenv("API_PORT", "8080"))
    tz_default: str = os.getenv("TZ_DEFAULT", "UTC")

    jobs_exchange: str = os.getenv("JOBS_EXCHANGE", "jobs")
    jobs_queue: str = os.getenv("JOBS_QUEUE", "jobs.queue")
    delay_exchange: str = os.getenv("DELAY_EXCHANGE", "jobs.delay")
    delay_queue: str = os.getenv("DELAY_QUEUE", "jobs.delay.queue")

    base_retry_seconds: int = int(os.getenv("BASE_RETRY_SECONDS", "5"))
    max_attempts: int = int(os.getenv("MAX_ATTEMPTS", "5"))

    log_retention_days: int = int(os.getenv("LOG_RETENTION_DAYS", "14"))

@lru_cache
def get_settings() -> Settings:
    return Settings()
