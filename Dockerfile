# ── build stage ───────────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder

# confluent-kafka needs librdkafka headers; install then remove dev packages
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ── runtime stage ─────────────────────────────────────────────────────────────
FROM python:3.12-slim AS runtime

# Only the shared lib is needed at runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
        librdkafka1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy installed packages from build stage
COPY --from=builder /install /usr/local

# Copy application code
COPY config/   ./config/
COPY producer/ ./producer/
COPY consumer/ ./consumer/
COPY schemas/  ./schemas/

# Make packages importable as top-level modules
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

# Default: run website event producer
# Override CMD in docker-compose for other services
CMD ["python", "-m", "producer.website_event_producer"]
