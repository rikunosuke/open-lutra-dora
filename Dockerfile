# OpenLUTRA - Backend (FastAPI)
#
# Independent of the robot's middleware: recording and live monitoring run in a
# recorder service (ros2-recorder/ or dora-recorder/).

FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    ffmpeg \
    python3 \
    python3-venv \
    && rm -rf /var/lib/apt/lists/*

RUN curl -LsSf https://astral.sh/uv/install.sh | sh
ENV PATH="/root/.local/bin:$PATH"

WORKDIR /app

# Copy dependency files first for better caching
COPY backend/pyproject.toml backend/uv.lock ./

RUN uv venv && uv sync --no-dev --frozen

COPY backend/app/ ./app/
COPY config/ ./config/
COPY .env.example .env

RUN mkdir -p /data/output

EXPOSE 8000

ENV OUTPUT_DIR=/data/output
ENV HOST=0.0.0.0
ENV PORT=8000

# --locked reports a pyproject.toml / uv.lock mismatch as such instead of
# re-resolving, which --offline could not complete anyway.
CMD ["sh", "-c", "exec uv run --locked --offline uvicorn app.main:app --host $HOST --port $PORT"]
