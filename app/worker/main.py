import asyncio
import json
from datetime import datetime, timezone
from bson import ObjectId
import aio_pika

from app.common.config import get_settings
from app.common.mongo import db, now_utc, expires_at
from app.common.rabbit import ensure_infrastructure, publish_job
from app.worker.tasks import run_task

settings = get_settings()


def delay_for_attempt(attempt: int) -> int:
    """Exponential backoff in milliseconds for retries."""
    seconds = settings.base_retry_seconds * (2 ** max(0, attempt - 1))
    return int(seconds * 1000)


async def handle_message(message: aio_pika.IncomingMessage):
    async with message.process():
        msg = json.loads(message.body)
        execution_id = msg["execution_id"]
        attempt = int(msg.get("attempt", 0))
        task = msg["task"]

        # Fetch the execution
        execution = await db.executions.find_one({"_id": ObjectId(execution_id)})
        if not execution:
            # Execution deleted? Ack and skip
            return

        # Prevent duplicate running
        if execution["status"] in ("running", "succeeded"):
            return  # Already processed

        # Mark as running
        await db.executions.update_one(
            {"_id": ObjectId(execution_id)},
            {"$set": {"status": "running", "started_at": now_utc()}}
        )

        try:
            # Execute the task
            await run_task(task)
            await asyncio.sleep(5) # delay to inspect the message in rabbit

            # Mark as succeeded
            await db.executions.update_one(
                {"_id": ObjectId(execution_id)},
                {"$set": {"status": "succeeded", "finished_at": now_utc(), "last_error": None}}
            )

        except Exception as e:
            new_attempt = attempt + 1
            err = str(e)

            if new_attempt <= settings.max_attempts:
                # Retry with exponential backoff
                retry_msg = {
                    "execution_id": execution_id,
                    "job_id": msg.get("job_id"),
                    "task": task,
                    "attempt": new_attempt,
                }
                publish_job(retry_msg, delay_ms=delay_for_attempt(new_attempt))

                # Update execution status back to queued with error
                await db.executions.update_one(
                    {"_id": ObjectId(execution_id)},
                    {"$set": {"status": "queued", "last_error": err}}
                )
            else:
                # Max attempts reached → mark as failed
                await db.executions.update_one(
                    {"_id": ObjectId(execution_id)},
                    {"$set": {"status": "failed", "finished_at": now_utc(), "last_error": err}}
                )


async def main():
    ensure_infrastructure()
    connection = await aio_pika.connect_robust(settings.rabbit_url)
    channel = await connection.channel()

    # Ensure fair dispatch
    await channel.set_qos(prefetch_count=1)

    queue = await channel.declare_queue(settings.jobs_queue, durable=True)
    await queue.consume(handle_message)

    print("[worker] started and waiting for messages...")
    await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
