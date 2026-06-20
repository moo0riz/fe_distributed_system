# ── Stage 1: Build ─────────────────────────────────────────────────────────
FROM python:3.11-slim AS builder

WORKDIR /build

COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ── Stage 2: Runtime ───────────────────────────────────────────────────────
FROM python:3.11-slim

# Non-root user untuk keamanan
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

WORKDIR /app

# Copy installed packages dari builder
COPY --from=builder /install /usr/local

# Copy source code
COPY --chown=appuser:appgroup . ./aggregator/

# Buat direktori data dengan permission yang benar
RUN mkdir -p /var/lib/aggregator && chown appuser:appgroup /var/lib/aggregator

USER appuser

EXPOSE 8080

# Default: jalankan aggregator API
# Untuk worker, override CMD di docker-compose.yml
CMD ["uvicorn", "aggregator.main:app", "--host", "0.0.0.0", "--port", "8080", "--workers", "1"]
