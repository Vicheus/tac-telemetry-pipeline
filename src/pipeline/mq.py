"""RabbitMQ topology declaration, resilient connections, and DLQ consumer helpers."""

import logging
import queue
import threading
import time
from typing import Callable, Iterator, Optional, Tuple, Type

import pika
from pika.adapters.thread_safe_connection import Channel

from pipeline.config import Settings
from pipeline.models import PoisonMessageError, TelemetryEvent, parse_telemetry_message

EXCHANGE_RAW = "telemetry.raw"
EXCHANGE_DLX = "telemetry.dlx"

QUEUE_RAW_DB = "q.telemetry.raw_db"
QUEUE_ROLLING = "q.telemetry.rolling"
QUEUE_PARQUET = "q.telemetry.parquet"
QUEUE_DLQ = "q.telemetry.dlq"


def declare_topology(channel: Channel) -> None:
    """Declare fan-out exchange, 3 durable worker queues, and DLX/DLQ."""
    channel.exchange_declare(exchange=EXCHANGE_RAW, exchange_type="fanout", durable=True)
    channel.exchange_declare(exchange=EXCHANGE_DLX, exchange_type="fanout", durable=True)

    channel.queue_declare(queue=QUEUE_DLQ, durable=True)
    channel.queue_bind(queue=QUEUE_DLQ, exchange=EXCHANGE_DLX, routing_key="")

    dlx_args = {"x-dead-letter-exchange": EXCHANGE_DLX}
    for queue_name in (QUEUE_RAW_DB, QUEUE_ROLLING, QUEUE_PARQUET):
        channel.queue_declare(queue=queue_name, durable=True, arguments=dlx_args)
        channel.queue_bind(queue=queue_name, exchange=EXCHANGE_RAW, routing_key="")


def connect_rabbitmq(
    url: str,
    stop_event: threading.Event,
    logger: logging.Logger,
) -> pika.Connection:
    """Connect to RabbitMQ with exponential backoff until stop_event is set."""
    delay = 1.0
    params = pika.URLParameters(url)
    while not stop_event.is_set():
        try:
            return pika.Connection(params)
        except (pika.exceptions.AMQPError, OSError, TimeoutError) as exc:
            logger.warning(
                "rabbitmq_connect_retry",
                extra={"event": "rabbitmq_connect_retry", "retry_delay_s": delay, "error": str(exc)},
            )
            stop_event.wait(delay)
            delay = min(delay * 2.0, 15.0)
    raise InterruptedError("Shutdown requested while connecting to RabbitMQ")


class ConfirmedPublisher:
    """Thread-safe publisher wrapper waiting for broker Basic.Ack/Basic.Nack confirms."""

    def __init__(self, channel: Channel) -> None:
        self._channel = channel
        self._lock = threading.Lock()
        self._pending: dict[int, Tuple[threading.Event, list[Optional[bool]]]] = {}
        self._early_results: dict[int, bool] = {}
        self._channel.confirm_delivery(self._on_confirm)

    def _on_confirm(self, method_frame: pika.frame.Method) -> None:
        tag = method_frame.method.delivery_tag
        multiple = method_frame.method.multiple
        acked = isinstance(method_frame.method, pika.spec.Basic.Ack)

        with self._lock:
            if multiple:
                matched_tags = [k for k in self._pending if k <= tag]
                for k in matched_tags:
                    evt, result = self._pending.pop(k)
                    result[0] = acked
                    evt.set()
            else:
                entry = self._pending.pop(tag, None)
                if entry is not None:
                    evt, result = entry
                    result[0] = acked
                    evt.set()
                else:
                    self._early_results[tag] = acked

    def publish(
        self,
        exchange: str,
        routing_key: str,
        body: bytes,
        properties: Optional[pika.BasicProperties] = None,
        mandatory: bool = False,
        timeout: float = 10.0,
    ) -> None:
        """Publish a message and block until the broker confirms or nacks it."""
        evt = threading.Event()
        result: list[Optional[bool]] = [None]
        published_tag: list[Optional[int]] = [None]

        def _on_publish(tag: int) -> None:
            with self._lock:
                published_tag[0] = tag
                if tag in self._early_results:
                    result[0] = self._early_results.pop(tag)
                    evt.set()
                else:
                    self._pending[tag] = (evt, result)

        self._channel.basic_publish(
            exchange=exchange,
            routing_key=routing_key,
            body=body,
            properties=properties,
            mandatory=mandatory,
            on_publish=_on_publish,
        )

        deadline = time.monotonic() + timeout
        while not evt.is_set():
            if not self._channel.is_open:
                tag = published_tag[0]
                if tag is not None:
                    with self._lock:
                        self._pending.pop(tag, None)
                raise pika.exceptions.AMQPConnectionError("Channel closed before publisher confirm")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                tag = published_tag[0]
                if tag is not None:
                    with self._lock:
                        self._pending.pop(tag, None)
                raise TimeoutError(f"Timed out waiting for publisher confirm after {timeout}s")
            evt.wait(timeout=min(0.25, remaining))

        if not result[0]:
            raise pika.exceptions.NackError([])


def consume_queue(
    channel: Channel,
    queue_name: str,
    stop_event: threading.Event,
    inactivity_timeout: float = 1.0,
) -> Iterator[Tuple[Optional[pika.spec.Basic.Deliver], Optional[pika.BasicProperties], Optional[bytes]]]:
    """Yield (method, props, body) deliveries from a thread-safe Channel until stop_event."""
    deliveries: queue.Queue[
        Tuple[pika.spec.Basic.Deliver, pika.BasicProperties, bytes]
    ] = queue.Queue()
    cancelled = threading.Event()

    def _on_message(
        _ch: Channel,
        method: pika.spec.Basic.Deliver,
        props: pika.BasicProperties,
        body: bytes,
    ) -> None:
        deliveries.put((method, props, body))

    channel.add_on_cancel_callback(lambda _frame: cancelled.set())
    consumer_tag = channel.basic_consume(
        queue=queue_name,
        on_message_callback=_on_message,
        auto_ack=False,
    )

    try:
        while not stop_event.is_set():
            try:
                yield deliveries.get(timeout=inactivity_timeout)
            except queue.Empty:
                if cancelled.is_set() or not channel.is_open:
                    raise pika.exceptions.AMQPConnectionError(
                        f"Consumer {consumer_tag} closed on {queue_name}"
                    )
                yield (None, None, None)
    finally:
        if channel.is_open and not cancelled.is_set():
            try:
                channel.basic_cancel(consumer_tag)
            except Exception:
                pass


def retry_on_transient(
    fn: Callable[[], object],
    stop_event: threading.Event,
    logger: logging.Logger,
    event_name: str,
    transient_exceptions: Tuple[Type[BaseException], ...],
) -> bool:
    """Execute fn with in-process exponential backoff on transient failures.

    Returns True if fn succeeded, False if interrupted by stop_event.
    """
    delay = 1.0
    while not stop_event.is_set():
        try:
            fn()
            return True
        except transient_exceptions as exc:
            logger.warning(
                event_name,
                extra={"event": event_name, "retry_delay_s": delay, "error": str(exc)},
            )
            stop_event.wait(delay)
            delay = min(delay * 2.0, 15.0)
    return False


def consume_events(
    settings: Settings,
    queue_name: str,
    logger: logging.Logger,
    handler: Callable[[TelemetryEvent], bool],
    stop_event: threading.Event,
    prefetch_count: int = 50,
) -> None:
    """Consume JSON TelemetryEvent messages with DLQ routing on poison payloads.

    handler(event) returns True on ack-ready success, or False when shutdown
    interrupted a transient retry (leaving the message unacked for redelivery).
    """
    while not stop_event.is_set():
        conn = None
        try:
            conn = connect_rabbitmq(settings.rabbitmq_url, stop_event, logger)
            channel = conn.channel()
            declare_topology(channel)
            channel.basic_qos(prefetch_count=prefetch_count)
            logger.info(
                "consumer_started",
                extra={"event": "consumer_started", "queue": queue_name},
            )

            for method, _props, body in consume_queue(
                channel, queue_name, stop_event, inactivity_timeout=1.0
            ):
                if stop_event.is_set():
                    break
                if method is None or body is None:
                    continue

                try:
                    event = parse_telemetry_message(body)
                except PoisonMessageError as exc:
                    logger.warning(
                        "poison_message_sent_to_dlq",
                        extra={
                            "event": "poison_message_sent_to_dlq",
                            "queue": queue_name,
                            "error": str(exc),
                            "raw_preview": body[:200].decode("utf-8", errors="replace"),
                        },
                    )
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    continue

                if handler(event):
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                else:
                    break
        except InterruptedError:
            break
        except (pika.exceptions.AMQPError, TimeoutError) as exc:
            if not stop_event.is_set():
                logger.warning(
                    "rabbitmq_connection_lost",
                    extra={"event": "rabbitmq_connection_lost", "queue": queue_name, "error": str(exc)},
                )
                stop_event.wait(1.0)
        finally:
            if conn is not None and conn.is_open:
                try:
                    conn.close()
                except Exception:
                    pass
