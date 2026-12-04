"""Stateful RabbitMQ consumer computing rolling 60s aggregates into PostgreSQL."""

import signal
import threading
import time
from typing import List, Optional

import psycopg

from pipeline.config import load_settings
from pipeline.logging_setup import get_logger
from pipeline.models import TelemetryEvent
from pipeline.mq import QUEUE_ROLLING, consume_events, retry_on_transient
from pipeline.window import RollingAggregate, RollingWindowAggregator

UPSERT_ROLLING_SQL = """
INSERT INTO rolling_minute_aggregates (
    device_id,
    window_start,
    window_end,
    sample_count,
    warning_count,
    power_avg_w,
    power_min_w,
    power_max_w,
    power_std_w,
    frequency_avg_hz,
    frequency_min_hz,
    frequency_max_hz,
    frequency_max_dev_hz,
    updated_at
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (device_id, window_end) DO UPDATE SET
    window_start = EXCLUDED.window_start,
    sample_count = EXCLUDED.sample_count,
    warning_count = EXCLUDED.warning_count,
    power_avg_w = EXCLUDED.power_avg_w,
    power_min_w = EXCLUDED.power_min_w,
    power_max_w = EXCLUDED.power_max_w,
    power_std_w = EXCLUDED.power_std_w,
    frequency_avg_hz = EXCLUDED.frequency_avg_hz,
    frequency_min_hz = EXCLUDED.frequency_min_hz,
    frequency_max_hz = EXCLUDED.frequency_max_hz,
    frequency_max_dev_hz = EXCLUDED.frequency_max_dev_hz,
    updated_at = NOW()
"""

TRANSIENT_DB_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


class RollingAggregateWriter:
    """Manages PostgreSQL connection and idempotent UPSERT of rolling windows."""

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self._conn: Optional[psycopg.Connection] = None

    def _ensure_conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.database_url, autocommit=False)
        return self._conn

    def upsert_many(self, aggregates: List[RollingAggregate]) -> None:
        if not aggregates:
            return
        try:
            conn = self._ensure_conn()
            with conn.cursor() as cur:
                cur.executemany(
                    UPSERT_ROLLING_SQL,
                    [
                        (
                            a.device_id,
                            a.window_start,
                            a.window_end,
                            a.sample_count,
                            a.warning_count,
                            a.power_avg_w,
                            a.power_min_w,
                            a.power_max_w,
                            a.power_std_w,
                            a.frequency_avg_hz,
                            a.frequency_min_hz,
                            a.frequency_max_hz,
                            a.frequency_max_dev_hz,
                        )
                        for a in aggregates
                    ],
                )
            conn.commit()
        except TRANSIENT_DB_ERRORS:
            self.close()
            raise
        except Exception:
            if self._conn is not None and not self._conn.closed:
                self._conn.rollback()
            raise

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            try:
                self._conn.close()
            except Exception:
                pass
        self._conn = None


def run_worker() -> None:
    """Run the stateful rolling 1-minute window aggregator until SIGTERM/SIGINT."""
    settings = load_settings()
    logger = get_logger("rolling-agg-worker")
    stop_event = threading.Event()
    writer = RollingAggregateWriter(settings.database_url)
    aggregator = RollingWindowAggregator(
        window_seconds=settings.rolling_window_seconds,
        step_seconds=settings.rolling_step_seconds,
        buffer_seconds=settings.rolling_buffer_seconds,
    )

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info("shutdown_signal", extra={"event": "shutdown_signal", "signal": signum})
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    def handle_event(event: TelemetryEvent) -> bool:
        start = time.monotonic()
        emitted = aggregator.add_event(event)
        if not emitted:
            return True

        ok = retry_on_transient(
            fn=lambda: writer.upsert_many(emitted),
            stop_event=stop_event,
            logger=logger,
            event_name="rolling_upsert_retry",
            transient_exceptions=TRANSIENT_DB_ERRORS,
        )
        if ok:
            logger.info(
                "rolling_windows_upserted",
                extra={
                    "event": "rolling_windows_upserted",
                    "device_id": event.device_id,
                    "windows_count": len(emitted),
                    "latest_window_end": emitted[-1].window_end.isoformat(),
                    "sample_count": emitted[-1].sample_count,
                    "duration_ms": round((time.monotonic() - start) * 1000, 2),
                },
            )
        return ok

    try:
        consume_events(
            settings=settings,
            queue_name=QUEUE_ROLLING,
            logger=logger,
            handler=handle_event,
            stop_event=stop_event,
            prefetch_count=50,
        )
    finally:
        writer.close()
        logger.info("rolling_agg_worker_stopped", extra={"event": "rolling_agg_worker_stopped"})


if __name__ == "__main__":
    run_worker()
