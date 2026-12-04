"""Stateless RabbitMQ consumer persisting validated events into raw_telemetry."""

import signal
import threading
import time
from typing import Optional

import psycopg

from pipeline.config import load_settings
from pipeline.logging_setup import get_logger
from pipeline.models import TelemetryEvent
from pipeline.mq import QUEUE_RAW_DB, consume_events, retry_on_transient

INSERT_RAW_SQL = """
INSERT INTO raw_telemetry (
    event_id,
    device_id,
    observed_at,
    temperature_c,
    pressure_bar,
    power_w,
    frequency_hz,
    status
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT DO NOTHING
"""

TRANSIENT_DB_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


class RawTelemetryWriter:
    """Manages a persistent psycopg connection and idempotent inserts."""

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self._conn: Optional[psycopg.Connection] = None

    def _ensure_conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.database_url, autocommit=True)
        return self._conn

    def write(self, event: TelemetryEvent) -> None:
        try:
            conn = self._ensure_conn()
            with conn.cursor() as cur:
                cur.execute(
                    INSERT_RAW_SQL,
                    (
                        event.event_id,
                        event.device_id,
                        event.observed_at,
                        event.temperature_c,
                        event.pressure_bar,
                        event.power_w,
                        event.frequency_hz,
                        event.status,
                    ),
                )
        except TRANSIENT_DB_ERRORS:
            self.close()
            raise

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            try:
                self._conn.close()
            except Exception:
                pass
        self._conn = None


def run_worker() -> None:
    """Run the stateless raw_telemetry consumer until SIGTERM/SIGINT."""
    settings = load_settings()
    logger = get_logger("raw-db-worker")
    stop_event = threading.Event()
    writer = RawTelemetryWriter(settings.database_url)

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info("shutdown_signal", extra={"event": "shutdown_signal", "signal": signum})
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    def handle_event(event: TelemetryEvent) -> bool:
        start = time.monotonic()
        ok = retry_on_transient(
            fn=lambda: writer.write(event),
            stop_event=stop_event,
            logger=logger,
            event_name="postgres_write_retry",
            transient_exceptions=TRANSIENT_DB_ERRORS,
        )
        if ok:
            logger.info(
                "raw_telemetry_saved",
                extra={
                    "event": "raw_telemetry_saved",
                    "device_id": event.device_id,
                    "event_id": str(event.event_id),
                    "duration_ms": round((time.monotonic() - start) * 1000, 2),
                },
            )
        return ok

    try:
        consume_events(
            settings=settings,
            queue_name=QUEUE_RAW_DB,
            logger=logger,
            handler=handle_event,
            stop_event=stop_event,
            prefetch_count=50,
        )
    finally:
        writer.close()
        logger.info("raw_db_worker_stopped", extra={"event": "raw_db_worker_stopped"})


if __name__ == "__main__":
    run_worker()
