"""Kafka producer used by the ingestion API (SPEC §4.4, stage 2.4).

The producer is a process-wide singleton: it is started in the ASGI lifespan
handler and reused by every request. A failed publish must reach the caller,
so ``POST /api/uploads`` can roll back the batch instead of leaving an
"orphan" row that no worker will ever see.
"""

from __future__ import annotations

import asyncio
from typing import Final

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from shared.config import KafkaSettings
from shared.kafka_schemas import EventEnvelope
from shared.logging import get_logger

log = get_logger(__name__)

CLIENT_ID: Final = "admin-api"


class KafkaUnavailable(RuntimeError):
    """Broker is unreachable or rejected the message."""


class EventPublisher:
    """Thin async wrapper around :class:`AIOKafkaProducer`."""

    def __init__(
        self,
        settings: KafkaSettings | None = None,
        *,
        client_id: str = CLIENT_ID,
    ) -> None:
        self._settings = settings or KafkaSettings()
        self._client_id = client_id
        self._producer: AIOKafkaProducer | None = None
        self._lock = asyncio.Lock()

    @property
    def started(self) -> bool:
        return self._producer is not None

    async def start(self) -> None:
        async with self._lock:
            if self._producer is not None:
                return
            producer = AIOKafkaProducer(
                bootstrap_servers=self._settings.bootstrap,
                client_id=self._client_id,
                acks="all",
                enable_idempotence=True,
                linger_ms=5,
                compression_type="gzip",
                request_timeout_ms=10_000,
            )
            await producer.start()
            self._producer = producer
            log.info("kafka.producer_started", bootstrap=self._settings.bootstrap)

    async def stop(self) -> None:
        async with self._lock:
            producer, self._producer = self._producer, None
        if producer is not None:
            await producer.stop()
            log.info("kafka.producer_stopped")

    async def publish(self, event: EventEnvelope) -> None:
        """Publish with delivery confirmation; raise :class:`KafkaUnavailable`."""
        if self._producer is None:
            try:
                await self.start()
            except Exception as exc:
                raise KafkaUnavailable(
                    f"Kafka недоступна ({self._settings.bootstrap}): {exc}"
                ) from exc

        key = event.kafka_key
        try:
            await self._producer.send_and_wait(  # type: ignore[union-attr]
                event.event_type,
                key=None if key is None else key.encode("utf-8"),
                value=event.to_json(),
                headers=[("event_type", event.event_type.encode("utf-8"))],
                timestamp_ms=int(event.occurred_at.timestamp() * 1000),
            )
        except KafkaError as exc:
            raise KafkaUnavailable(f"Не удалось отправить событие: {exc}") from exc

        log.info(
            "kafka.published",
            topic=event.event_type,
            event_id=str(event.event_id),
            batch_id=str(getattr(event, "batch_id", "")) or None,
        )


_publisher: EventPublisher | None = None


def get_publisher() -> EventPublisher:
    """Return the process-wide publisher singleton."""
    global _publisher
    if _publisher is None:
        _publisher = EventPublisher()
    return _publisher


def publish_event_blocking(event: EventEnvelope, timeout: float = 15.0) -> None:
    """Synchronous publish for Django admin actions (which run in a thread).

    Creates a short-lived producer because the request thread has no access
    to the ASGI event loop that owns the singleton.
    """

    async def _run() -> None:
        publisher = EventPublisher(client_id="admin-action")
        await publisher.start()
        try:
            await publisher.publish(event)
        finally:
            await publisher.stop()

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(asyncio.wait_for(_run(), timeout=timeout))
    else:  # pragma: no cover - admin actions never run inside an event loop
        raise RuntimeError("publish_event_blocking нельзя вызывать из async-кода")
