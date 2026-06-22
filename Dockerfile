# ── Stage 1: builder ─────────────────────────────────────────────────────────
# Install Python packages into /install so the runtime stage is smaller.
FROM python:3.11-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt


# ── Stage 2: runtime ─────────────────────────────────────────────────────────
FROM python:3.11-slim AS runtime

# Only runtime system libraries — no build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
        curl \
    && rm -rf /var/lib/apt/lists/*

# Copy installed Python packages from builder
COPY --from=builder /install /usr/local

WORKDIR /app

# Copy source code
COPY agent/      ./agent/
COPY pipeline/   ./pipeline/
COPY data/       ./data/
COPY infra/      ./infra/
COPY run.py      .
COPY .env.example .

# Non-root user — prevents container breakout and follows least-privilege
RUN useradd --create-home --uid 1000 --shell /bin/bash appuser \
    && chown -R appuser:appuser /app
USER appuser

# AgentCore / ECS health-check port
EXPOSE 8080

# ECS + AgentCore health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=15s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Default: run the FastAPI HTTP server.
# Override CMD to run CLI commands:
#   docker run ... python run.py agent
#   docker run ... python run.py pipeline
ENTRYPOINT ["python", "-m", "uvicorn", "agent.api:app", \
            "--host", "0.0.0.0", "--port", "8080", "--log-level", "info"]
