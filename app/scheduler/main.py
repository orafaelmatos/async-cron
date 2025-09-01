import asyncio
from datetime import datetime, timezone, timedelta
from bson import ObjectId
from pymongo import ReturnDocument

from app.common.config import get_settings
from app.common.mongo import db, now_utc, expires_at
from app.common.schemas import compute_next_run
from app.common.rabbit import ensure_infrastructure, publish_job

settings = get_settings()

async def tick_once():
    now = now_utc()

    doc = await db.jobs.find_one(
        {"enabled": True, "next_run_at": {"$lte": now}}
    )

    if not doc:
        return False

    next_run = compute_next_run(now, doc["timezone"], doc.get("cron"), doc.get("interval_seconds"))
    updated = await db.jobs.find_one_and_update(
        {"_id": doc["_id"], "next_run_at": doc["next_run_at"]},
        {"$set": {"next_run_at": next_run, "updated_at": now}},
        return_document=ReturnDocument.BEFORE
    )
    if not updated:
        return False  # someone else updated, try next loop

    # Create execution doc
    exec_doc = {
        "job_id": updated["_id"],
        "status": "queued",
        "attempt": 0,
        "task": updated["task"],
        "created_at": now,
        "expires_at": expires_at(settings.log_retention_days),
    }
    res = await db.executions.insert_one(exec_doc)
    execution_id = res.inserted_id

    # Enqueue
    message = {
        "execution_id": str(execution_id),
        "job_id": str(updated["_id"]),
        "task": updated["task"],
        "attempt": 0,
    }
    publish_job(message, delay_ms=0)
    return True

async def main():
    ensure_infrastructure()
    while True:
        processed = await tick_once()
        await asyncio.sleep(0.5 if processed else 1.0)

if __name__ == "__main__":
    asyncio.run(main())
