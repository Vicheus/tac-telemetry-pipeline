"""Modbus TCP poller that decodes holding registers and publishes UTC JSON events."""

from datetime import datetime, timezone
import signal
import threading
import time
from typing import Optional

import pika
from pika.adapters.thread_safe_connection import Channel
from pymodbus.client import ModbusTcpClient
from pymodbus.exceptions import ModbusException

from pipeline.config import Settings, load_settings
from pipeline.logging_setup import get_logger
from pipeline.models import TelemetryEvent, decode_registers, make_event_id
from pipeline.mq import EXCHANGE_RAW, ConfirmedPublisher, connect_rabbitmq, declare_topology


def build_event(device_id: int, registers: list[int], observed_at: datetime) -> TelemetryEvent:
    """Decode Modbus registers and construct a validated TelemetryEvent."""
    decoded = decode_registers(registers)
    return TelemetryEvent(
        event_id=make_event_id(device_id, observed_at),
        device_id=device_id,
        observed_at=observed_at,
        temperature_c=float(decoded["temperature_c"]),
        pressure_bar=float(decoded["pressure_bar"]),
        power_w=float(decoded["power_w"]),
        frequency_hz=float(decoded["frequency_hz"]),
        status=int(decoded["status"]),  # type: ignore[arg-type]
    )


def run_poller(settings: Settings, stop_event: threading.Event) -> None:
    """Poll Modbus TCP at configured interval and publish persistent JSON to RabbitMQ."""
    logger = get_logger("poller")
    logger.info(
        "poller_starting",
        extra={
            "event": "poller_starting",
            "modbus_host": settings.modbus_host,
            "modbus_port": settings.modbus_port,
            "device_id": settings.modbus_device_id,
            "poll_interval_s": settings.poll_interval_seconds,
        },
    )

    mq_conn: Optional[pika.Connection] = None
    channel: Optional[Channel] = None
    publisher: Optional[ConfirmedPublisher] = None
    modbus_client: Optional[ModbusTcpClient] = None

    def ensure_mq() -> ConfirmedPublisher:
        nonlocal mq_conn, channel, publisher
        if (
            mq_conn is None
            or not mq_conn.is_open
            or channel is None
            or not channel.is_open
            or publisher is None
        ):
            mq_conn = connect_rabbitmq(settings.rabbitmq_url, stop_event, logger)
            channel = mq_conn.channel()
            declare_topology(channel)
            publisher = ConfirmedPublisher(channel)
        return publisher

    def ensure_modbus() -> ModbusTcpClient:
        nonlocal modbus_client
        if modbus_client is None or not modbus_client.connected:
            if modbus_client is not None:
                modbus_client.close()
            modbus_client = ModbusTcpClient(settings.modbus_host, port=settings.modbus_port)
            if not modbus_client.connect():
                raise ConnectionError(
                    f"Failed to connect to Modbus TCP {settings.modbus_host}:{settings.modbus_port}"
                )
        return modbus_client

    try:
        while not stop_event.is_set():
            tick_start = time.monotonic()
            try:
                client = ensure_modbus()
                result = client.read_holding_registers(
                    address=0, count=5, device_id=settings.modbus_device_id
                )
                if result.isError():
                    raise ModbusException(f"Modbus read error: {result}")

                observed_at = datetime.now(timezone.utc)
                event = build_event(settings.modbus_device_id, list(result.registers), observed_at)
                pub = ensure_mq()
                pub.publish(
                    exchange=EXCHANGE_RAW,
                    routing_key="",
                    body=event.model_dump_json().encode("utf-8"),
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                        message_id=str(event.event_id),
                    ),
                    mandatory=False,
                )
                logger.info(
                    "telemetry_published",
                    extra={
                        "event": "telemetry_published",
                        "device_id": event.device_id,
                        "event_id": str(event.event_id),
                        "observed_at": event.observed_at.isoformat(),
                        "power_w": event.power_w,
                        "frequency_hz": event.frequency_hz,
                        "status": event.status,
                    },
                )
            except InterruptedError:
                break
            except (ModbusException, ConnectionError, OSError, pika.exceptions.AMQPError, TimeoutError) as exc:
                logger.warning(
                    "poller_iteration_failed",
                    extra={"event": "poller_iteration_failed", "error": str(exc)},
                )
                if modbus_client is not None:
                    try:
                        modbus_client.close()
                    except Exception:
                        pass
                    modbus_client = None
                if mq_conn is not None:
                    if mq_conn.is_open:
                        try:
                            mq_conn.close()
                        except Exception:
                            pass
                    mq_conn = None
                    channel = None
                    publisher = None

            elapsed = time.monotonic() - tick_start
            sleep_for = max(0.0, settings.poll_interval_seconds - elapsed)
            stop_event.wait(sleep_for)
    finally:
        if modbus_client is not None:
            try:
                modbus_client.close()
            except Exception:
                pass
        if mq_conn is not None and mq_conn.is_open:
            try:
                mq_conn.close()
            except Exception:
                pass
        logger.info("poller_stopped", extra={"event": "poller_stopped"})


def main() -> None:
    stop_event = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    signal.signal(signal.SIGINT, lambda *_: stop_event.set())
    run_poller(load_settings(), stop_event)


if __name__ == "__main__":
    main()
