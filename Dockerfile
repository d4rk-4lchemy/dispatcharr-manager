# ============================================================
# Stage 1 — Base image with system dependencies (ffmpeg, etc.)
# ============================================================
FROM python:3.11-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# System dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    gcc \
    libffi-dev \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# ============================================================
# Stage 2 — Copy project
# ============================================================
FROM base AS runtime

# Create required directories
RUN mkdir -p /app/data
VOLUME /app/data

# Copy Python sources
COPY app.py .
COPY dispatcharr_client.py .
COPY dispatcharr_service.py .
COPY stream_checker.py .
COPY test_history.py .

# Copy static & templates
COPY static ./static
COPY templates ./templates

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt

RUN pip install --upgrade pip && \
    pip install -r /tmp/requirements.txt

EXPOSE 9292

# Start Flask + Socket.IO server
CMD ["python", "app.py"]
