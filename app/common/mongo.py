from datetime import datetime, timedelta, timezone
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING, IndexModel
from .config import get_settings

settings = get_settings()

client = AsyncIOMotorClient(settings.mongo_url)
db = client[settings.mongo_db]

async def init_indexes():
    await db.jobs.create_index([("enabled", ASCENDING), ("next_run_at", ASCENDING)])
    await db.executions.create_index([("job_id", ASCENDING), ("created_at", ASCENDING)])
    # TTL on executions by 'expires_at' field
    await db.executions.create_index(
        [("expires_at", ASCENDING)],
        expireAfterSeconds=0
    )

def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def expires_at(days: int) -> datetime:
    return now_utc() + timedelta(days=days)
