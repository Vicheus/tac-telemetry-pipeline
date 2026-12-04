"""Environment-driven configuration for pipeline services."""

from dataclasses import dataclass
import os
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Runtime settings loaded from environment variables."""

    modbus_host: str = os.getenv("MODBUS_HOST", "modbus-sim")
    modbus_port: int = int(os.getenv("MODBUS_PORT", "5020"))
    modbus_device_id: int = int(os.getenv("MODBUS_DEVICE_ID", "1"))
    poll_interval_seconds: float = float(os.getenv("POLL_INTERVAL_SECONDS", "1.0"))

    rabbitmq_url: str = os.getenv("RABBITMQ_URL", "amqp://telemetry:telemetry@rabbitmq:5672/")
    database_url: str = os.getenv(
        "DATABASE_URL", "postgresql://telemetry:telemetry@postgres:5432/telemetry"
    )

    parquet_dir: Path = Path(os.getenv("PARQUET_DIR", "/app/data/parquet"))
    parquet_batch_size: int = int(os.getenv("PARQUET_BATCH_SIZE", "60"))
    parquet_flush_seconds: float = float(os.getenv("PARQUET_FLUSH_SECONDS", "30.0"))

    rolling_window_seconds: int = int(os.getenv("ROLLING_WINDOW_SECONDS", "60"))
    rolling_step_seconds: int = int(os.getenv("ROLLING_STEP_SECONDS", "10"))
    rolling_buffer_seconds: int = int(os.getenv("ROLLING_BUFFER_SECONDS", "120"))

    elt_interval_seconds: int = int(os.getenv("ELT_INTERVAL_SECONDS", "60"))


def load_settings() -> Settings:
    """Construct a fresh Settings snapshot from current environment."""
    return Settings(
        modbus_host=os.getenv("MODBUS_HOST", "modbus-sim"),
        modbus_port=int(os.getenv("MODBUS_PORT", "5020")),
        modbus_device_id=int(os.getenv("MODBUS_DEVICE_ID", "1")),
        poll_interval_seconds=float(os.getenv("POLL_INTERVAL_SECONDS", "1.0")),
        rabbitmq_url=os.getenv("RABBITMQ_URL", "amqp://telemetry:telemetry@rabbitmq:5672/"),
        database_url=os.getenv(
            "DATABASE_URL", "postgresql://telemetry:telemetry@postgres:5432/telemetry"
        ),
        parquet_dir=Path(os.getenv("PARQUET_DIR", "/app/data/parquet")),
        parquet_batch_size=int(os.getenv("PARQUET_BATCH_SIZE", "60")),
        parquet_flush_seconds=float(os.getenv("PARQUET_FLUSH_SECONDS", "30.0")),
        rolling_window_seconds=int(os.getenv("ROLLING_WINDOW_SECONDS", "60")),
        rolling_step_seconds=int(os.getenv("ROLLING_STEP_SECONDS", "10")),
        rolling_buffer_seconds=int(os.getenv("ROLLING_BUFFER_SECONDS", "120")),
        elt_interval_seconds=int(os.getenv("ELT_INTERVAL_SECONDS", "60")),
    )
