# One image, different entrypoints (design §13). Pick the role at runtime, e.g.:
#   docker run img uvicorn api.main:app --host 0.0.0.0 --port 8000
#   docker run img python -m workers.fanout
#   docker run img python -m workers.scheduler
#   docker run img python -m workers.delivery
#   docker run img python -m workers.reaper
FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml ./
RUN pip install --no-cache-dir \
    "fastapi>=0.110" "uvicorn[standard]>=0.29" "psycopg[binary,pool]>=3.1" \
    "redis>=5.0" "httpx>=0.27" "pydantic>=2.6" "pydantic-settings>=2.2"

COPY . .

# Default role: ingestion API. Override CMD to run a worker.
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
