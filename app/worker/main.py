import json
import pika
from datetime import datetime, timezone
from bson import ObjectId

from app.common.config import get_settings
from app.common.mongo import db, now_utc, expires_at
from app.worker.tasks import run_task
from app.common.rabbit import ensure_infrastructure, publish_job

settings = get_settings()

def delay_for_attempt(attempt: int) -> int:
    # exponential backoff in milliseconds
    seconds = settings.base_retry_seconds * (2 ** max(0, attempt - 1))
    return int(seconds * 1000)

def process_message(ch, method, properties, body):
    msg = json.loads(body.decode("utf-8"))
    execution_id = msg["execution_id"]
    attempt = int(msg.get("attempt", 0))
    task = msg["task"]

    async def handle():
        now = now_utc()
        # mark running
        await db.executions.update_one(
            {"_id": ObjectId(execution_id)},
            {"$set": {"status": "running", "started_at": now}}
        )
        try:
            result = await run_task(task)
            await db.executions.update_one(
                {"_id": ObjectId(execution_id)},
                {"$set": {"status": "succeeded", "finished_at": now_utc(), "last_error": None}}
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            err = str(e)
            new_attempt = attempt + 1
            if new_attempt <= settings.max_attempts:
                retry_msg = {
                    "execution_id": execution_id,
                    "job_id": msg.get("job_id"),
                    "task": task,
                    "attempt": new_attempt,
                }
                publish_job(retry_msg, delay_ms=delay_for_attempt(new_attempt))
                await db.executions.update_one(
                    {"_id": ObjectId(execution_id)},
                    {"$set": {"status": "queued", "last_error": err}}
                )
            else:
                await db.executions.update_one(
                    {"_id": ObjectId(execution_id)},
                    {"$set": {"status": "failed", "finished_at": now_utc(), "last_error": err}}
                )
            ch.basic_ack(delivery_tag=method.delivery_tag)

    import asyncio
    asyncio.get_event_loop().create_task(handle())

def main():
    ensure_infrastructure()
    params = pika.URLParameters(settings.rabbit_url)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()

    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue=settings.jobs_queue, on_message_callback=process_message, auto_ack=False)
    print("[worker] waiting for messages...")
    try:
        ch.start_consuming()
    except KeyboardInterrupt:
        ch.stop_consuming()
    finally:
        conn.close()

if __name__ == "__main__":
    main()
