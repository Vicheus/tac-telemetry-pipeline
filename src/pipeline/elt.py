"""Dirty-bucket incremental ELT for UTC hourly and daily telemetry aggregations."""

import argparse
import signal
import threading
import time
from typing import Dict

import psycopg
from psycopg import sql

from pipeline.config import load_settings
from pipeline.logging_setup import get_logger

ELT_JOB_NAME = "hourly_daily_elt"
ELT_ADVISORY_LOCK_ID = 420420

UPSERT_BUCKETS_SQL = sql.SQL(
    """
    WITH dirty_buckets AS (
        SELECT DISTINCT
            device_id,
            date_trunc(%s, observed_at, 'UTC') AS bucket_start
        FROM raw_telemetry
        WHERE ingested_at > %s AND ingested_at <= %s
    ),
    recomputed AS (
        SELECT
            d.device_id,
            d.bucket_start,
            COUNT(*)::INT AS sample_count,
            COUNT(*) FILTER (WHERE r.status = 1)::INT AS warning_count,
            AVG(r.power_w) AS power_avg_w,
            MIN(r.power_w) AS power_min_w,
            MAX(r.power_w) AS power_max_w,
            COALESCE(STDDEV_POP(r.power_w), 0.0) AS power_std_w,
            AVG(r.frequency_hz) AS frequency_avg_hz,
            MIN(r.frequency_hz) AS frequency_min_hz,
            MAX(r.frequency_hz) AS frequency_max_hz,
            MAX(ABS(r.frequency_hz - 50.0)) AS frequency_max_dev_hz
        FROM raw_telemetry r
        INNER JOIN dirty_buckets d
            ON r.device_id = d.device_id
           AND date_trunc(%s, r.observed_at, 'UTC') = d.bucket_start
        GROUP BY d.device_id, d.bucket_start
    )
    INSERT INTO {target_table} (
        device_id,
        bucket_start,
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
    SELECT
        device_id,
        bucket_start,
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
        NOW()
    FROM recomputed
    ON CONFLICT (device_id, bucket_start) DO UPDATE SET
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
)


def run_elt_once(conn: psycopg.Connection) -> Dict[str, int]:
    """Execute one atomic dirty-bucket ELT pass guarded by a Postgres advisory lock."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (ELT_ADVISORY_LOCK_ID,))
            lock_row = cur.fetchone()
            if not lock_row or not lock_row[0]:
                return {"dirty_hours": 0, "dirty_days": 0}

            cur.execute(
                "SELECT last_ingested_at FROM elt_watermarks WHERE job_name = %s FOR UPDATE",
                (ELT_JOB_NAME,),
            )
            wm_row = cur.fetchone()
            if wm_row is None:
                cur.execute(
                    """
                    INSERT INTO elt_watermarks (job_name, last_ingested_at)
                    VALUES (%s, '1970-01-01T00:00:00Z')
                    ON CONFLICT (job_name) DO NOTHING
                    """,
                    (ELT_JOB_NAME,),
                )
                cur.execute(
                    "SELECT last_ingested_at FROM elt_watermarks WHERE job_name = %s FOR UPDATE",
                    (ELT_JOB_NAME,),
                )
                wm_row = cur.fetchone()
            assert wm_row is not None
            last_ingested_at = wm_row[0]

            cur.execute(
                "SELECT MAX(ingested_at) FROM raw_telemetry WHERE ingested_at > %s",
                (last_ingested_at,),
            )
            max_row = cur.fetchone()
            new_watermark = max_row[0] if max_row else None
            if new_watermark is None:
                return {"dirty_hours": 0, "dirty_days": 0}

            cur.execute(
                UPSERT_BUCKETS_SQL.format(target_table=sql.Identifier("hourly_telemetry_agg")),
                ("hour", last_ingested_at, new_watermark, "hour"),
            )
            dirty_hours = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

            cur.execute(
                UPSERT_BUCKETS_SQL.format(target_table=sql.Identifier("daily_telemetry_agg")),
                ("day", last_ingested_at, new_watermark, "day"),
            )
            dirty_days = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

            cur.execute(
                """
                UPDATE elt_watermarks
                SET last_ingested_at = %s, updated_at = NOW()
                WHERE job_name = %s
                """,
                (new_watermark, ELT_JOB_NAME),
            )

            return {"dirty_hours": dirty_hours, "dirty_days": dirty_days}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run incremental hourly & daily telemetry ELT.")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--once", action="store_true", help="Run a single ELT pass and exit.")
    group.add_argument(
        "--interval",
        type=int,
        default=None,
        help="Run continuously every N seconds.",
    )
    args = parser.parse_args()

    settings = load_settings()
    logger = get_logger("elt-worker")
    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info("shutdown_signal", extra={"event": "shutdown_signal", "signal": signum})
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    interval = args.interval if args.interval is not None else settings.elt_interval_seconds

    while not stop_event.is_set():
        start = time.monotonic()
        try:
            with psycopg.connect(settings.database_url, autocommit=False) as conn:
                counts = run_elt_once(conn)
            logger.info(
                "elt_completed",
                extra={
                    "event": "elt_completed",
                    "dirty_hours": counts["dirty_hours"],
                    "dirty_days": counts["dirty_days"],
                    "duration_ms": round((time.monotonic() - start) * 1000, 2),
                },
            )
        except Exception as exc:
            logger.error("elt_failed", extra={"event": "elt_failed", "error": str(exc)})
            if args.once:
                raise SystemExit(1)

        if args.once:
            break
        stop_event.wait(interval)

    logger.info("elt_worker_stopped", extra={"event": "elt_worker_stopped"})


if __name__ == "__main__":
    main()
