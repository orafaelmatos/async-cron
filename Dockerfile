FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app /app/app
COPY .env /app/.env

# Entrypoint determined by docker-compose service command
CMD ["bash", "-lc", "echo 'Specify a command, e.g. uvicorn app.api.main:app --host 0.0.0.0 --port 8080' && sleep infinity"]
