"""Micro-batched RabbitMQ consumer writing Hive-partitioned Parquet files atomically."""

from collections import defaultdict
from datetime import datetime, timezone
import os
from pathlib import Path
import signal
import threading
import time
from typing import Dict, List, Optional, Tuple
from uuid import UUID, uuid4

import pika
import pyarrow as pa
import pyarrow.parquet as pq

from pipeline.config import load_settings
from pipeline.logging_setup import get_logger
from pipeline.models import PoisonMessageError, TelemetryEvent, parse_telemetry_message
from pipeline.mq import (
    QUEUE_PARQUET,
    connect_rabbitmq,
    consume_queue,
    declare_topology,
)

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("schema_version", pa.int16(), nullable=False),
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("device_id", pa.int32(), nullable=False),
        pa.field("observed_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("temperature_c", pa.float64(), nullable=False),
        pa.field("pressure_bar", pa.float64(), nullable=False),
        pa.field("power_w", pa.float64(), nullable=False),
        pa.field("frequency_hz", pa.float64(), nullable=False),
        pa.field("status", pa.int16(), nullable=False),
    ]
)


def write_parquet_batch(
    events: List[TelemetryEvent],
    base_dir: Path,
    ingested_at: Optional[datetime] = None,
) -> List[Path]:
    """Deduplicate a batch by event_id and write Hive-partitioned Parquet atomically.

    Partition layout: <base_dir>/date=YYYY-MM-DD/hour=HH/part-<utc_ts>-<uuid8>.parquet
    """
    if not events:
        return []

    ingest_ts = (ingested_at or datetime.now(timezone.utc)).astimezone(timezone.utc)

    deduped: Dict[UUID, TelemetryEvent] = {}
    for ev in events:
        deduped.setdefault(ev.event_id, ev)

    partitions: Dict[Tuple[str, str], List[TelemetryEvent]] = defaultdict(list)
    for ev in deduped.values():
        utc = ev.observed_at.astimezone(timezone.utc)
        partitions[(utc.strftime("%Y-%m-%d"), utc.strftime("%H"))].append(ev)

    written: List[Path] = []
    ts_slug = ingest_ts.strftime("%Y%m%dT%H%M%SZ")

    for (date_str, hour_str), part_events in partitions.items():
        part_dir = base_dir / f"date={date_str}" / f"hour={hour_str}"
        part_dir.mkdir(parents=True, exist_ok=True)

        filename = f"part-{ts_slug}-{uuid4().hex[:8]}.parquet"
        final_path = part_dir / filename
        tmp_path = part_dir / f".{filename}.tmp"

        table = pa.Table.from_pydict(
            {
                "schema_version": [ev.schema_version for ev in part_events],
                "event_id": [str(ev.event_id) for ev in part_events],
                "device_id": [ev.device_id for ev in part_events],
                "observed_at": [ev.observed_at.astimezone(timezone.utc) for ev in part_events],
                "ingested_at": [ingest_ts for _ in part_events],
                "temperature_c": [ev.temperature_c for ev in part_events],
                "pressure_bar": [ev.pressure_bar for ev in part_events],
                "power_w": [ev.power_w for ev in part_events],
                "frequency_hz": [ev.frequency_hz for ev in part_events],
                "status": [ev.status for ev in part_events],
            },
            schema=PARQUET_SCHEMA,
        )

        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, final_path)
        written.append(final_path)

    return written


def run_worker() -> None:
    """Consume q.telemetry.parquet, flush batches atomically, and ACK only post-flush."""
    settings = load_settings()
    logger = get_logger("parquet-worker")
    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info("shutdown_signal", extra={"event": "shutdown_signal", "signal": signum})
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    while not stop_event.is_set():
        conn = None
        buffer: List[Tuple[int, TelemetryEvent]] = []
        last_flush = time.monotonic()

        try:
            conn = connect_rabbitmq(settings.rabbitmq_url, stop_event, logger)
            channel = conn.channel()
            declare_topology(channel)
            prefetch = max(settings.parquet_batch_size + 40, 100)
            channel.basic_qos(prefetch_count=prefetch)
            logger.info(
                "parquet_worker_started",
                extra={
                    "event": "parquet_worker_started",
                    "queue": QUEUE_PARQUET,
                    "batch_size": settings.parquet_batch_size,
                    "flush_seconds": settings.parquet_flush_seconds,
                },
            )

            def _flush() -> None:
                nonlocal buffer, last_flush
                if not buffer:
                    last_flush = time.monotonic()
                    return
                start = time.monotonic()
                events = [ev for _tag, ev in buffer]
                paths = write_parquet_batch(events, settings.parquet_dir)
                for tag, _ev in buffer:
                    channel.basic_ack(delivery_tag=tag)
                logger.info(
                    "parquet_batch_flushed",
                    extra={
                        "event": "parquet_batch_flushed",
                        "record_count": len(events),
                        "files_written": [str(p) for p in paths],
                        "duration_ms": round((time.monotonic() - start) * 1000, 2),
                    },
                )
                buffer = []
                last_flush = time.monotonic()

            for method, _props, body in consume_queue(
                channel, QUEUE_PARQUET, stop_event, inactivity_timeout=1.0
            ):
                if method is not None and body is not None:
                    try:
                        event = parse_telemetry_message(body)
                    except PoisonMessageError as exc:
                        logger.warning(
                            "poison_message_sent_to_dlq",
                            extra={
                                "event": "poison_message_sent_to_dlq",
                                "queue": QUEUE_PARQUET,
                                "error": str(exc),
                                "raw_preview": body[:200].decode("utf-8", errors="replace"),
                            },
                        )
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    else:
                        buffer.append((method.delivery_tag, event))

                elapsed = time.monotonic() - last_flush
                should_flush = (
                    len(buffer) >= settings.parquet_batch_size
                    or (buffer and elapsed >= settings.parquet_flush_seconds)
                    or stop_event.is_set()
                )
                if should_flush:
                    _flush()

                if stop_event.is_set():
                    break

            if stop_event.is_set() and buffer and channel.is_open:
                _flush()
        except InterruptedError:
            break
        except (pika.exceptions.AMQPError, TimeoutError) as exc:
            if not stop_event.is_set():
                logger.warning(
                    "rabbitmq_connection_lost",
                    extra={"event": "rabbitmq_connection_lost", "queue": QUEUE_PARQUET, "error": str(exc)},
                )
                stop_event.wait(1.0)
        finally:
            if conn is not None and conn.is_open:
                try:
                    conn.close()
                except Exception:
                    pass

    logger.info("parquet_worker_stopped", extra={"event": "parquet_worker_stopped"})


if __name__ == "__main__":
    run_worker()
