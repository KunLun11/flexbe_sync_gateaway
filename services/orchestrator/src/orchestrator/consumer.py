"""batch.parsed consumer for the orchestrator (SPEC §6.3)."""

from __future__ import annotations

from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord
from shared.kafka_schemas import (
    TOPIC_BATCH_PARSED,
    TOPIC_BATCH_PARSED_DLQ,
    BatchParsed,
    EventSchemaError,
    parse_event,
)
from shared.logging import get_logger
from shared.messaging import EventPublisher

from orchestrator.config import OrchestratorSettings
from orchestrator.sync import SyncEngine

log = get_logger(__name__)


class OrchestratorConsumer:
    def __init__(
        self,
        settings: OrchestratorSettings,
        engine: SyncEngine,
        publisher: EventPublisher,
    ) -> None:
        self._settings = settings
        self._engine = engine
        self._publisher = publisher
        self._consumer = AIOKafkaConsumer(
            TOPIC_BATCH_PARSED,
            bootstrap_servers=settings.kafka.bootstrap,
            group_id=settings.kafka_consumer_group,
            client_id="orchestrator",
            enable_auto_commit=False,
            auto_offset_reset=settings.kafka.auto_offset_reset,
            max_poll_interval_ms=600_000,
        )

    async def start(self) -> None:
        await self._consumer.start()
        log.info(
            "orchestrator.consumer_started",
            topics=[TOPIC_BATCH_PARSED],
            group=self._settings.kafka_consumer_group,
        )

    async def stop(self) -> None:
        await self._consumer.stop()
        log.info("orchestrator.consumer_stopped")

    async def run(self) -> None:
        async for message in self._consumer:
            await self.handle(message)

    async def handle(self, message: ConsumerRecord) -> None:
        try:
            event = parse_event(message.topic, message.value)
        except EventSchemaError as exc:
            log.warning("event.schema_error", topic=message.topic, error=str(exc))
            await self._publisher.publish_dlq(
                TOPIC_BATCH_PARSED_DLQ,
                {
                    "event_type": TOPIC_BATCH_PARSED,
                    "error_code": type(exc).__name__,
                    "error_message": str(exc),
                    "raw": message.value.decode("utf-8", errors="replace"),
                },
            )
            await self._consumer.commit()
            return

        if not isinstance(event, BatchParsed):
            log.error("event.unexpected_type", event_type=event.event_type)
            await self._consumer.commit()
            return

        await self._engine.handle(event)
        await self._consumer.commit()
