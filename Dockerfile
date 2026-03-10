# ── Build stage ──────────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /app

# Install dependencies into a separate prefix so they can be copied cleanly
COPY requirements.txt .
RUN pip install --upgrade pip \
 && pip install --prefix=/install --no-cache-dir -r requirements.txt


# ── Runtime stage ─────────────────────────────────────────────────────────────
FROM python:3.12-slim

# Create a non-root user for security
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

WORKDIR /app

# Bring in installed packages from the builder stage
COPY --from=builder /install /usr/local

# Copy application source
COPY main.py .

# Ensure the non-root user owns the working directory
RUN chown -R appuser:appgroup /app
USER appuser

# Environment variable documentation (values supplied at runtime)
# Required:
#   NEWS_API_KEY          — NewsAPI.org API key
#   KINESIS_STREAM_NAME   — Target AWS Kinesis Data Stream name
# Optional:
#   AWS_REGION            — AWS region (default: us-east-1)
#   AWS_ACCESS_KEY_ID     — AWS credential (or use IAM role)
#   AWS_SECRET_ACCESS_KEY — AWS credential (or use IAM role)
#   NEWS_QUERY            — Full-text search query (default: technology OR finance OR markets)
#   NEWS_LANGUAGE         — Article language code (default: en)
#   NEWS_PAGE_SIZE        — Articles per request, max 100 (default: 100)
#   POLL_INTERVAL_SECONDS — Seconds between polls (default: 60)
#   AWS_ENDPOINT_URL      — Override endpoint, e.g. for LocalStack (optional)

CMD ["python", "main.py"]