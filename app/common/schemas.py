from __future__ import annotations
from datetime import datetime, timezone
from typing import Optional, Literal, Any, Dict
from pydantic import BaseModel, Field, field_validator
from croniter import croniter
from zoneinfo import ZoneInfo
from datetime import timedelta

class TaskConfig(BaseModel):
    # Simple tasks supported
    type: Literal["print", "webhook"] = "print"
    # For 'print'
    message: Optional[str] = None
    # For 'webhook'
    url: Optional[str] = None
    method: Literal["POST", "GET"] = "POST"
    payload: Optional[Dict[str, Any]] = None

class JobCreate(BaseModel):
    name: str = Field(..., examples=["daily-report"])
    enabled: bool = True
    timezone: str = "UTC"

    # Choose either cron or interval_seconds
    cron: Optional[str] = Field(None, examples=["*/5 * * * *"])
    interval_seconds: Optional[int] = Field(None, ge=1, examples=[30])

    task: TaskConfig = Field(default_factory=TaskConfig)

    @field_validator("timezone")
    @classmethod
    def validate_tz(cls, v: str) -> str:
        try:
            ZoneInfo(v)
            return v
        except Exception:
            raise ValueError("Invalid IANA timezone name")

    @field_validator("cron")
    @classmethod
    def validate_cron(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if not croniter.is_valid(v):
            raise ValueError("Invalid cron expression")
        return v

    @field_validator("interval_seconds")
    @classmethod
    def validate_interval(cls, v: Optional[int], info):
        return v

    @field_validator("task")
    @classmethod
    def validate_task(cls, v: TaskConfig) -> TaskConfig:
        if v.type == "webhook":
            if not v.url:
                raise ValueError("task.url is required for webhook")
        if v.type == "print":
            if not v.message:
                v.message = "(no message provided)"
        return v

    @field_validator("enabled")
    @classmethod
    def validate_mode(cls, v, info):
        return v

    @field_validator("name")
    @classmethod
    def validate_name(cls, v):
        if not v or not v.strip():
            raise ValueError("name is required")
        return v.strip()

    @field_validator("interval_seconds")
    @classmethod
    def at_least_one_strategy(cls, v, info):
        cron = info.data.get("cron")
        interval_seconds = v
        if not cron and not interval_seconds:
            raise ValueError("Either 'cron' or 'interval_seconds' must be provided")
        return v

class JobOut(BaseModel):
    id: str
    name: str
    enabled: bool
    timezone: str
    cron: Optional[str] = None
    interval_seconds: Optional[int] = None
    task: TaskConfig
    next_run_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime

class ExecutionOut(BaseModel):
    id: str
    job_id: Optional[str] = None
    status: Literal["queued", "running", "succeeded", "failed"]
    attempt: int
    task: TaskConfig
    created_at: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    last_error: Optional[str] = None

def compute_next_run(now: datetime, timezone_name: str, cron: Optional[str], interval_seconds: Optional[int]) -> datetime:
    tz = ZoneInfo(timezone_name)
    now_tz = now.astimezone(tz)
    if cron:
        it = croniter(cron, now_tz)
        nxt_local = it.get_next(datetime)
        return nxt_local.astimezone(timezone.utc)
    else:
        return (now_tz + timedelta(seconds=interval_seconds or 60)).astimezone(timezone.utc)
