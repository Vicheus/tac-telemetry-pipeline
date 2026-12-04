#!/usr/bin/env python3
"""Publish three poison messages to telemetry.raw to demonstrate DLQ routing."""

import json
import threading
from uuid import uuid4

import pika

from pipeline.config import load_settings
from pipeline.logging_setup import get_logger
from pipeline.mq import EXCHANGE_RAW, connect_rabbitmq, declare_topology


def main() -> None:
    settings = load_settings()
    logger = get_logger("inject-bad-event")
    stop_event = threading.Event()

    conn = connect_rabbitmq(settings.rabbitmq_url, stop_event, logger)
    try:
        ch = conn.channel()
        declare_topology(ch)

        poison_payloads = [
            # 1) Invalid JSON bytes
            b"{not-valid-json",
            # 2) Valid JSON with naive timestamp (no timezone offset)
            json.dumps(
                {
                    "schema_version": 1,
                    "event_id": str(uuid4()),
                    "device_id": 1,
                    "observed_at": "2026-12-04T10:00:00",
                    "temperature_c": 25.0,
                    "pressure_bar": 10.0,
                    "power_w": 1000.0,
                    "frequency_hz": 50.0,
                    "status": 0,
                }
            ).encode("utf-8"),
            # 3) Valid JSON with out-of-range frequency (0.0 Hz)
            json.dumps(
                {
                    "schema_version": 1,
                    "event_id": str(uuid4()),
                    "device_id": 1,
                    "observed_at": "2026-12-04T10:00:01Z",
                    "temperature_c": 25.0,
                    "pressure_bar": 10.0,
                    "power_w": 1000.0,
                    "frequency_hz": 0.0,
                    "status": 0,
                }
            ).encode("utf-8"),
        ]

        for idx, payload in enumerate(poison_payloads, start=1):
            ch.basic_publish(
                exchange=EXCHANGE_RAW,
                routing_key="",
                body=payload,
                properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
            )
            logger.info(
                "poison_message_published",
                extra={
                    "event": "poison_message_published",
                    "index": idx,
                    "preview": payload[:120].decode("utf-8", errors="replace"),
                },
            )
    finally:
        if conn.is_open:
            conn.close()


if __name__ == "__main__":
    main()
