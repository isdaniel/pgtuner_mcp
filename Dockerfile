FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY src/ ./src/
COPY pyproject.toml .

# Install the package
RUN pip install --no-cache-dir -e .

# Run as an unprivileged user (the package is installed above, as root)
RUN useradd --system --uid 10001 --no-create-home pgtuner
USER pgtuner

# Set environment variables
# PGTUNER_HOST: listen on all interfaces *inside* the container so a published
# port works; the default outside Docker is 127.0.0.1. Publish it on loopback
# (-p 127.0.0.1:8080:8080) together with PGTUNER_ALLOWED_HOSTS=localhost,127.0.0.1
# (Host/Origin validation is off for a non-loopback bind unless that is set),
# or set PGTUNER_AUTH_TOKEN before exposing it.
ENV PYTHONUNBUFFERED=1     PGTUNER_HOST=0.0.0.0

# Expose port for SSE mode
EXPOSE 8080

# Default entrypoint
ENTRYPOINT ["python", "-m", "pgtuner_mcp"]

# Default to stdio mode
CMD ["--mode", "stdio"]
