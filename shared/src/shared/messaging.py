"""Small Kafka helpers shared by the worker services.

The admin service keeps its own publisher (it also needs a blocking variant
for Django admin actions); parser/orchestrator/audit reuse this module.
"""

from __future__ import annotations

import json
from typing import Any

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from shared.config import KafkaSettings
from shared.kafka_schemas import EventEnvelope
from shared.logging import get_logger

log = get_logger(__name__)


class KafkaUnavailable(RuntimeError):
    """Broker is unreachable or rejected the message."""


class EventPublisher:
    """Idempotent producer with delivery confirmation."""

    def __init__(self, settings: KafkaSettings, *, client_id: str) -> None:
        self._settings = settings
        self._client_id = client_id
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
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
        log.info("kafka.producer_started", client_id=self._client_id)

    async def stop(self) -> None:
        producer, self._producer = self._producer, None
        if producer is not None:
            await producer.stop()
            log.info("kafka.producer_stopped", client_id=self._client_id)

    async def publish(self, event: EventEnvelope) -> None:
        await self.publish_raw(
            event.event_type,
            key=event.kafka_key,
            value=event.to_json(),
            occurred_at_ms=int(event.occurred_at.timestamp() * 1000),
            event_id=str(event.event_id),
        )

    async def publish_raw(
        self,
        topic: str,
        *,
        key: str | None,
        value: bytes,
        occurred_at_ms: int | None = None,
        event_id: str | None = None,
    ) -> None:
        if self._producer is None:
            try:
                await self.start()
            except Exception as exc:
                raise KafkaUnavailable(
                    f"Kafka недоступна ({self._settings.bootstrap}): {exc}"
                ) from exc

        try:
            await self._producer.send_and_wait(  # type: ignore[union-attr]
                topic,
                key=None if key is None else key.encode("utf-8"),
                value=value,
                timestamp_ms=occurred_at_ms,
            )
        except KafkaError as exc:
            raise KafkaUnavailable(f"Не удалось отправить в {topic}: {exc}") from exc

        log.info("kafka.published", topic=topic, event_id=event_id)

    async def publish_dlq(
        self,
        dlq_topic: str,
        payload: dict[str, Any],
        *,
        batch_id: str | None = None,
    ) -> None:
        await self.publish_raw(
            dlq_topic,
            key=batch_id,
            value=json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8"),
        )


__all__ = ["EventPublisher", "KafkaUnavailable"]
