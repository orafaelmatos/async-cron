from __future__ import annotations
from datetime import datetime, timezone, timedelta
from typing import List, Optional
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from bson import ObjectId
from zoneinfo import ZoneInfo

from app.common.config import get_settings
from app.common.mongo import db, init_indexes, now_utc, expires_at
from app.common.schemas import JobCreate, JobOut, ExecutionOut, compute_next_run, TaskConfig
from app.common.rabbit import ensure_infrastructure, publish_job

app = FastAPI(title="Mini Crontab as a Service", version="0.1.0")
settings = get_settings()

def oid_str(oid) -> str:
    return str(oid)

def job_out(doc) -> JobOut:
    return JobOut(
        id=oid_str(doc["_id"]),
        name=doc["name"],
        enabled=doc["enabled"],
        timezone=doc["timezone"],
        cron=doc.get("cron"),
        interval_seconds=doc.get("interval_seconds"),
        task=doc["task"],
        next_run_at=doc.get("next_run_at"),
        created_at=doc["created_at"],
        updated_at=doc["updated_at"],
    )

def execution_out(doc) -> ExecutionOut:
    return ExecutionOut(
        id=oid_str(doc["_id"]),
        job_id=str(doc.get("job_id")) if doc.get("job_id") else None,
        status=doc["status"],
        attempt=doc["attempt"],
        task=doc["task"],
        created_at=doc["created_at"],
        started_at=doc.get("started_at"),
        finished_at=doc.get("finished_at"),
        last_error=doc.get("last_error"),
    )

@app.on_event("startup")
async def startup_event():
    await init_indexes()
    ensure_infrastructure()

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.post("/jobs", response_model=JobOut)
async def create_job(payload: JobCreate):
    now = now_utc()
    next_run_at = compute_next_run(now, payload.timezone, payload.cron, payload.interval_seconds)
    doc = {
        "name": payload.name,
        "enabled": payload.enabled,
        "timezone": payload.timezone,
        "cron": payload.cron,
        "interval_seconds": payload.interval_seconds,
        "task": payload.task.model_dump(),
        "next_run_at": next_run_at,
        "created_at": now,
        "updated_at": now,
    }
    res = await db.jobs.insert_one(doc)
    doc["_id"] = res.inserted_id
    return job_out(doc)

@app.get("/jobs", response_model=List[JobOut])
async def list_jobs():
    items = []
    async for doc in db.jobs.find().sort("created_at", -1):
        items.append(job_out(doc))
    return items

@app.get("/jobs/{id}", response_model=JobOut)
async def get_job(id: str):
    doc = await db.jobs.find_one({"_id": ObjectId(id)})
    if not doc:
        raise HTTPException(status_code=404, detail="not found")
    return job_out(doc)

class JobPatch(BaseModel):
    name: Optional[str] = None
    enabled: Optional[bool] = None
    cron: Optional[str] = None
    interval_seconds: Optional[int] = None
    timezone: Optional[str] = None
    task: Optional[TaskConfig] = None

@app.patch("/jobs/{id}", response_model=JobOut)
async def patch_job(id: str, payload: JobPatch):
    doc = await db.jobs.find_one({"_id": ObjectId(id)})
    if not doc:
        raise HTTPException(status_code=404, detail="not found")

    update = {"updated_at": now_utc()}
    for k, v in payload.model_dump(exclude_unset=True).items():
        if v is not None:
            update[k] = v if k != "task" else v.model_dump()

    # Recompute next_run_at if timing changed
    if any(k in update for k in ["cron", "interval_seconds", "timezone"]):
        update["next_run_at"] = compute_next_run(
            now_utc(), update.get("timezone", doc["timezone"]), update.get("cron", doc.get("cron")), update.get("interval_seconds", doc.get("interval_seconds"))
        )

    await db.jobs.update_one({"_id": ObjectId(id)}, {"$set": update})
    doc = await db.jobs.find_one({"_id": ObjectId(id)})
    return job_out(doc)

@app.delete("/jobs/{id}")
async def delete_job(id: str):
    res = await db.jobs.delete_one({"_id": ObjectId(id)})
    if res.deleted_count == 0:
        raise HTTPException(status_code=404, detail="not found")
    return {"deleted": True}

@app.post("/jobs/{id}/run-now", response_model=ExecutionOut)
async def run_now(id: str):
    doc = await db.jobs.find_one({"_id": ObjectId(id)})
    if not doc:
        raise HTTPException(status_code=404, detail="job not found")
    now = now_utc()
    exec_doc = {
        "job_id": doc["_id"],
        "status": "queued",
        "attempt": 0,
        "task": doc["task"],
        "created_at": now,
        "expires_at": expires_at(settings.log_retention_days),
    }
    res = await db.executions.insert_one(exec_doc)
    exec_doc["_id"] = res.inserted_id

    message = {
        "execution_id": str(exec_doc["_id"]),
        "job_id": str(doc["_id"]),
        "task": doc["task"],
        "attempt": 0,
    }
    publish_job(message, delay_ms=0)
    return execution_out(exec_doc)

@app.get("/executions", response_model=List[ExecutionOut])
async def list_executions(limit: int = 50):
    items = []
    async for doc in db.executions.find().sort("created_at", -1).limit(min(limit, 200)):
        items.append(execution_out(doc))
    return items

@app.get("/executions/{id}", response_model=ExecutionOut)
async def get_execution(id: str):
    doc = await db.executions.find_one({"_id": ObjectId(id)})
    if not doc:
        raise HTTPException(status_code=404, detail="not found")
    return execution_out(doc)
