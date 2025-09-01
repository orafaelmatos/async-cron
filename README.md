# Mini Crontab as a Service

A lightweight **job scheduling and execution platform** that combines the simplicity of `crontab` with the scalability of a modern **queue-driven, asynchronous architecture**.  
With this service, you can define recurring tasks using cron expressions or fixed intervals, queue them through RabbitMQ, and track their executions in MongoDB — all through a clean REST API powered by FastAPI.  

Think of it as a **self-hosted mini “cloud scheduler”** that is:
- **Queue-first**: every execution is published into RabbitMQ, ready for workers to consume.
- **Async-native**: fully non-blocking, built with Python’s async stack (FastAPI + Motor).
- **Observable**: all jobs and executions are persisted, with built-in retention and health checks.
- **Extensible**: add your own task types (webhooks, messages, custom handlers) without modifying the core scheduling engine.


## Features

- **REST API** for job management:
  - Create, list, update, delete jobs
  - Run jobs immediately (`/jobs/{id}/run-now`)
- **Asynchronous execution** using RabbitMQ as a task queue
- **Flexible scheduling**:
  - Cron expressions (`*/5 * * * *`)
  - Fixed interval in seconds
- **IANA timezone support**
- **Execution tracking**:
  - Store history of executions
  - Automatic expiration using MongoDB TTL indexes
- **Healthcheck endpoint** for monitoring


## Stack
- Python 3.11
- FastAPI, Uvicorn
- RabbitMQ (with a dead-letter delay pattern)
- MongoDB (Motor async driver)
- croniter (cron expressions) + interval support
- httpx (webhook task)
- Docker Compose for local development

## API Overview
   - **Jobs**
      - POST /jobs → Create a job
      - GET /jobs → List jobs
      - GET /jobs/{id} → Get job details
      - PATCH /jobs/{id} → Update job
      - DELETE /jobs/{id} → Delete job
      - POST /jobs/{id}/run-now → Queue execution immediately

   - **Executions**
      - GET /executions → List recent executions
      - GET /executions/{id} → Get execution details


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
