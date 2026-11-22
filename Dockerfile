# --- Stage 1: Builder ---
FROM python:3.10-slim AS builder

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    g++ \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
# Build wheels into a local wheelhouse
RUN pip install --no-cache-dir --user -r requirements.txt

# --- Stage 2: Final Minimal Runtime ---
FROM python:3.10-slim AS runtime

WORKDIR /app

# Only install runtime shared libraries (no gcc/g++)
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy only the compiled Python packages from the builder stage
COPY --from=builder /root/.local /root/.local
ENV PATH=/root/.local/bin:$PATH

COPY . .

CMD ["python", "-m", "generator.run_generator"]