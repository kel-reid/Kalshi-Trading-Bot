# --- Stage 1: Build dependencies ---
FROM python:3.12-slim AS builder

WORKDIR /build

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Install build dependencies (e.g. compiler for native libs)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Copy setup file and source folders so wheel building can resolve local package modules
COPY setup.py config.py /build/
COPY auth /build/auth
COPY data /build/data
COPY strategy /build/strategy
COPY execution /build/execution
COPY utils /build/utils

# Build wheels for the package and its dependencies
RUN pip install --upgrade pip && \
    pip wheel --no-cache-dir --wheel-dir /build/wheels .

# --- Stage 2: Runtime image ---
FROM python:3.12-slim AS runner

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/home/trader/.local/bin:$PATH"

# Create a non-privileged system user/group
RUN groupadd -g 10001 trader && \
    useradd -u 10001 -g trader -m -s /bin/bash trader

# Copy wheels from builder and install them (this installs our local package + all third-party dependencies)
COPY --from=builder /build/wheels /app/wheels
RUN pip install --upgrade pip && \
    pip install --no-cache-dir --no-index --find-links=/app/wheels /app/wheels/* && \
    rm -rf /app/wheels

# Copy application files (like main.py) and change ownership to the non-privileged user
COPY --chown=trader:trader . /app/

RUN mkdir -p /var/lib/kalshi-fill-spool && chown trader:trader /var/lib/kalshi-fill-spool
RUN mkdir -p /var/lib/kalshi-recorded-data && chown trader:trader /var/lib/kalshi-recorded-data

# Switch to the non-privileged user
USER trader

# Expose metrics port
EXPOSE 8000

# Container healthcheck querying the Prometheus metrics endpoint
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/metrics', timeout=2)" || exit 1

# Run the strategy
ENTRYPOINT ["python", "main.py"]
