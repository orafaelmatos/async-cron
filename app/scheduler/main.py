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

    # Find one job due for execution
    job = await db.jobs.find_one(
        {"enabled": True, "next_run_at": {"$lte": now}}
    )
    if not job:
        return False

    # Check if there is already a queued or running execution
    existing = await db.executions.find_one({
        "job_id": job["_id"],
        "status": {"$in": ["queued", "running"]}
    })
    if existing:
        return False  # skip this job

    last_exec = await db.executions.find_one(
        {"job_id": job["_id"]},
        sort=[("created_at", -1)]
    )
    if last_exec and last_exec["status"] == "succeeded":
        return False

    # Compute next_run_at safely
    next_run = compute_next_run(now, job["timezone"], job.get("cron"), job.get("interval_seconds"))
    if next_run <= now:
        # fallback: schedule next_run at least 1 second in the future
        next_run = now + timedelta(seconds=job.get("interval_seconds", 60))

    # Atomically update next_run_at
    updated = await db.jobs.find_one_and_update(
        {"_id": job["_id"], "next_run_at": {"$lte": now}},
        {"$set": {"next_run_at": next_run, "updated_at": now}},
        return_document=ReturnDocument.BEFORE
    )
    if not updated:
        return False  # another scheduler tick updated this job

    # Create execution document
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

    # Publish to RabbitMQ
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
    print("[scheduler] started...")
    while True:
        processed = await tick_once()
        # Faster loop if we processed a job, slower if idle
        await asyncio.sleep(0.5 if processed else 1.0)


if __name__ == "__main__":
    asyncio.run(main())
