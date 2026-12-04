"""End-to-end integration tests running inside Docker against RabbitMQ and PostgreSQL."""

from datetime import datetime, timedelta, timezone
import json
import os
import time
from uuid import uuid4

import pika
import psycopg

from pipeline.config import load_settings
from pipeline.elt import run_elt_once
from pipeline.mq import EXCHANGE_RAW, QUEUE_DLQ, declare_topology


def _wait_for(predicate, timeout_s: float = 20.0, interval_s: float = 0.5):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        res = predicate()
        if res:
            return res
        time.sleep(interval_s)
    raise TimeoutError(f"Condition not met within {timeout_s}s")


def test_live_simulator_persists_to_raw_and_rolling() -> None:
    """Verify live modbus-sim -> poller -> RabbitMQ -> Postgres raw & rolling tables."""
    settings = load_settings()
    with psycopg.connect(settings.database_url) as conn:
        def _has_raw() -> int:
            row = conn.execute(
                "SELECT COUNT(*) FROM raw_telemetry WHERE device_id = 1"
            ).fetchone()
            return int(row[0]) if row and row[0] >= 3 else 0

        raw_count = _wait_for(_has_raw, timeout_s=20.0)
        assert raw_count >= 3

        sample = conn.execute(
            """
            SELECT observed_at, frequency_hz, power_w
            FROM raw_telemetry
            WHERE device_id = 1
            ORDER BY observed_at DESC
            LIMIT 1
            """
        ).fetchone()
        assert sample is not None
        assert sample[0].tzinfo is not None
        assert 40.0 <= sample[1] <= 65.0
        assert 0.0 <= sample[2] <= 65535.0

        def _has_rolling() -> int:
            row = conn.execute(
                "SELECT COUNT(*) FROM rolling_minute_aggregates WHERE device_id = 1"
            ).fetchone()
            return int(row[0]) if row and row[0] >= 1 else 0

        rolling_count = _wait_for(_has_rolling, timeout_s=25.0)
        assert rolling_count >= 1


def test_elt_handles_late_historical_events_idempotently() -> None:
    """Verify dirty-bucket ELT picks up late historical events in hourly & daily views."""
    settings = load_settings()
    test_device_id = 99001
    base_hour = (datetime.now(timezone.utc) - timedelta(days=2)).replace(
        hour=14, minute=0, second=0, microsecond=0
    )
    ev1_time = base_hour + timedelta(minutes=15)
    ev2_time = base_hour + timedelta(minutes=45)

    with psycopg.connect(settings.database_url, autocommit=False) as conn:
        try:
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO raw_telemetry (
                        event_id, device_id, observed_at,
                        temperature_c, pressure_bar, power_w, frequency_hz, status
                    ) VALUES (%s, %s, %s, 25.0, 10.0, 1000.0, 50.0, 0)
                    """,
                    (uuid4(), test_device_id, ev1_time),
                )
            run_elt_once(conn)

            row1 = conn.execute(
                """
                SELECT sample_count, power_avg_w, warning_count
                FROM v_hourly_telemetry
                WHERE device_id = %s AND bucket_start = %s
                """,
                (test_device_id, base_hour),
            ).fetchone()
            assert row1 == (1, 1000.0, 0)

            # Insert second late event into the same historical hour.
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO raw_telemetry (
                        event_id, device_id, observed_at,
                        temperature_c, pressure_bar, power_w, frequency_hz, status
                    ) VALUES (%s, %s, %s, 26.0, 10.1, 1200.0, 50.05, 1)
                    """,
                    (uuid4(), test_device_id, ev2_time),
                )
            run_elt_once(conn)

            hour_row = conn.execute(
                """
                SELECT sample_count, power_avg_w, warning_count
                FROM v_hourly_telemetry
                WHERE device_id = %s AND bucket_start = %s
                """,
                (test_device_id, base_hour),
            ).fetchone()
            assert hour_row == (2, 1100.0, 1)

            day_bucket = base_hour.replace(hour=0)
            day_row = conn.execute(
                """
                SELECT sample_count, power_avg_w, warning_count
                FROM v_daily_telemetry
                WHERE device_id = %s AND bucket_start = %s
                """,
                (test_device_id, day_bucket),
            ).fetchone()
            assert day_row == (2, 1100.0, 1)
        finally:
            with conn.transaction():
                conn.execute("DELETE FROM raw_telemetry WHERE device_id = %s", (test_device_id,))
                conn.execute("DELETE FROM hourly_telemetry_agg WHERE device_id = %s", (test_device_id,))
                conn.execute("DELETE FROM daily_telemetry_agg WHERE device_id = %s", (test_device_id,))


def test_poison_message_routes_to_dlq() -> None:
    """Publish a malformed payload to telemetry.raw and verify DLQ delivery."""
    settings = load_settings()
    marker = f"e2e_poison_{uuid4().hex}"
    bad_payload = json.dumps({"marker": marker, "broken": True}).encode("utf-8")

    conn = pika.Connection(pika.URLParameters(settings.rabbitmq_url))
    try:
        ch = conn.channel()
        declare_topology(ch)
        ch.basic_publish(
            exchange=EXCHANGE_RAW,
            routing_key="",
            body=bad_payload,
            properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
        )

        matched_queues = set()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and len(matched_queues) < 3:
            method, props, body = ch.basic_get(queue=QUEUE_DLQ, auto_ack=False)
            if method is None:
                time.sleep(0.25)
                continue

            if marker.encode("utf-8") in body:
                headers = (props.headers or {}) if props else {}
                death_queue = headers.get("x-first-death-queue")
                if death_queue:
                    matched_queues.add(death_queue)
                ch.basic_ack(delivery_tag=method.delivery_tag)
            # Leave unrelated DLQ messages unacked until conn.close() so basic_get advances past them.

        assert matched_queues == {
            "q.telemetry.raw_db",
            "q.telemetry.rolling",
            "q.telemetry.parquet",
        }
    finally:
        conn.close()
