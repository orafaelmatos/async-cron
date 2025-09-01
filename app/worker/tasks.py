from __future__ import annotations
import asyncio
from typing import Dict, Any
import httpx

class TaskError(Exception):
    pass

async def run_task(task: Dict[str, Any]):
    t = task.get("type")
    if t == "print":
        # Simulate some async I/O
        await asyncio.sleep(0.1)
        print(f"[task:print] {task.get('message')}")
        return {"ok": True}
    elif t == "webhook":
        url = task.get("url")
        method = task.get("method", "POST").upper()
        payload = task.get("payload") or {}
        timeout = httpx.Timeout(10.0, connect=5.0)
        async with httpx.AsyncClient(timeout=timeout) as client:
            try:
                if method == "POST":
                    r = await client.post(url, json=payload)
                else:
                    r = await client.get(url, params=payload)
                if r.status_code >= 500:
                    raise TaskError(f"server error {r.status_code}")
                elif r.status_code >= 400:
                    # Do not retry client errors by throwing TaskError? We'll still raise to mark failed
                    raise TaskError(f"client error {r.status_code}: {r.text[:200]}")
                return {"ok": True, "status_code": r.status_code}
            except Exception as e:
                raise TaskError(str(e))
    else:
        raise TaskError(f"unknown task type: {t}")
