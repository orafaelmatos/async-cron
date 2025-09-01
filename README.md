# Mini Crontab as a Service

A simple, production-leaning job scheduler built with **Python + FastAPI + RabbitMQ + MongoDB**.
- **API** (FastAPI): manage schedules, trigger ad-hoc runs, and query execution history.
- **Scheduler**: resolves due schedules to executions and enqueues jobs.
- **Worker**: consumes jobs, runs tasks (print/webhook), and handles retries with exponential backoff via a delay queue.

## Stack
- Python 3.11
- FastAPI, Uvicorn
- RabbitMQ (with a dead-letter delay pattern)
- MongoDB (Motor async driver)
- croniter (cron expressions) + interval support
- httpx (webhook task)
- Docker Compose for local development

## Quickstart

1. **Clone or extract**
   ```bash
   docker compose up -d --build
   ```

2. **Set up environment variablest**
   ```bash
      MONGO_URL=mongodb://mongo:27017
      MONGO_DB=cron_service
      RABBITMQ_URL=amqp://guest:guest@rabbit:5672/
      LOG_RETENTION_DAYS=7
   ```

3. **Create a job (interval every 15s)**
   ```bash
   curl -X POST http://localhost:8080/jobs -H "content-type: application/json" -d '{
     "name": "say-hello",
     "interval_seconds": 15,
     "task": {"type": "print", "message": "Hello from the worker!"}
   }'
   ```

4. **List executions**
   ```bash
   curl http://localhost:8080/executions
   ```

4. **Webhook example (POST to a test URL)**
   ```bash
   curl -X POST http://localhost:8080/jobs -H "content-type: application/json" -d '{
     "name": "ping-echo",
     "interval_seconds": 30,
     "task": {"type": "webhook", "url": "https://httpbin.org/post", "payload": {"hello": "world"}}
   }'
   ```

5. **Run a job now**
   ```bash
   curl -X POST http://localhost:8080/jobs/{scheduleId}/run-now
   ```

6. **Cron example (every minute)**
   ```bash
   curl -X POST http://localhost:8080/jobs -H "content-type: application/json" -d '{
     "name": "minutely",
     "cron": "*/1 * * * *",
     "task": {"type": "print", "message": "Once a minute"}
   }'
   ```

## Design highlights

- **Delay queue with DLX**: retries use a per-message TTL and a dead-letter exchange that routes back to the main jobs queue.
- **Idempotent scheduling**: the scheduler updates `next_run_at` atomically before enqueuing.
- **Retention**: execution logs TTL via `expires_at`.
- **Timezone aware**: cron expressions evaluated in schedule's `timezone` then normalized to UTC.

## What to improve next

- Auth (API key header).
- More task types (email with SMTP, S3 upload, SQL task).
- Web UI dashboard (Next.js or React + WebSocket updates).
- Metrics `/metrics` endpoints for Prometheus.
- Multi-scheduler leader election (if you want HA).
