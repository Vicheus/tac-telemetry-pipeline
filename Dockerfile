FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

# Keep upstream simulator repository completely unmodified.
RUN git clone --depth 1 https://github.com/rajat-bhardwaj/mock-modbus-sim.git /opt/mock-modbus-sim

COPY pyproject.toml ./
COPY src/ ./src/
COPY sql/ ./sql/
COPY scripts/ ./scripts/
COPY tests/ ./tests/

RUN pip install --no-cache-dir -e ".[dev]"

CMD ["python", "-m", "pipeline.raw_db_worker"]
