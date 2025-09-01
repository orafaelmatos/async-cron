import json
import pika
from typing import Any, Dict
from .config import get_settings
from pika.exceptions import AMQPConnectionError
import time

settings = get_settings()

def get_connection(retries=5, delay=3):
    for i in range(retries):
        try:
            params = pika.URLParameters(settings.rabbit_url)
            return pika.BlockingConnection(params)
        except AMQPConnectionError:
            print(f"RabbitMQ not ready, retrying in {delay}s... ({i+1}/{retries})")
            time.sleep(delay)
    raise Exception("Could not connect to RabbitMQ after retries")

def ensure_infrastructure():
    # Declare exchanges/queues and DLX-based delay pipe.
    conn = get_connection()
    ch = conn.channel()

    # Jobs exchange and queue
    ch.exchange_declare(exchange=settings.jobs_exchange, exchange_type="direct", durable=True)
    ch.queue_declare(queue=settings.jobs_queue, durable=True, arguments={})
    ch.queue_bind(queue=settings.jobs_queue, exchange=settings.jobs_exchange, routing_key="")

    # Delay exchange/queue with DLX that routes back to jobs exchange
    ch.exchange_declare(exchange=settings.delay_exchange, exchange_type="direct", durable=True)
    ch.queue_declare(
        queue=settings.delay_queue,
        durable=True,
        arguments={
            "x-dead-letter-exchange": settings.jobs_exchange,
            "x-dead-letter-routing-key": ""
        }
    )
    ch.queue_bind(queue=settings.delay_queue, exchange=settings.delay_exchange, routing_key="")

    ch.close()
    conn.close()

def publish_job(message: Dict[str, Any], delay_ms: int | None = None):
    body = json.dumps(message).encode("utf-8")
    conn = get_connection()
    ch = conn.channel()

    props = pika.BasicProperties(
        delivery_mode=2  # persistent
    )

    if delay_ms and delay_ms > 0:
        # Publish to delay exchange with per-message expiration; will dead-letter to the jobs exchange
        props.expiration = str(delay_ms)
        ch.basic_publish(
            exchange=settings.delay_exchange,
            routing_key="",
            body=body,
            properties=props
        )
    else:
        ch.basic_publish(
            exchange=settings.jobs_exchange,
            routing_key="",
            body=body,
            properties=props
        )

    ch.close()
    conn.close()
