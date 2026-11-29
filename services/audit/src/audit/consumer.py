"""Multi-topic audit consumer with buffer + offset bookkeeping."""

from __future__ import annotations

import asyncio
from typing import Any

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.structs import ConsumerRecord
from shared.kafka_schemas import (
    TOPIC_BATCH_PARSED,
    TOPIC_BATCH_SYNCED,
    TOPIC_FILE_UPLOADED,
    TOPIC_PRODUCT_FAILED,
    BatchParsed,
    BatchSynced,
    EventEnvelope,
    EventSchemaError,
    FileUploaded,
    ProductFailed,
    parse_event,
)
from shared.logging import get_logger

from audit.buffer import AuditBuffer, AuditRow
from audit.config import AuditSettings
from audit.pg_writer import AuditWriter

log = get_logger(__name__)

AUDITED_TOPICS = (
    TOPIC_FILE_UPLOADED,
    TOPIC_BATCH_PARSED,
    TOPIC_BATCH_SYNCED,
    TOPIC_PRODUCT_FAILED,
)


def event_to_row(event: EventEnvelope) -> AuditRow:
    vendor_code: str | None = None
    status: str | None = None
    error_code: str | None = None
    duration_ms: int | None = None

    if isinstance(event, BatchParsed):
        status = event.status
    elif isinstance(event, BatchSynced):
        duration_ms = event.duration_ms
    elif isinstance(event, ProductFailed):
        vendor_code = event.vendor_code
        status = "FAILED_PERMANENT"
        error_code = event.error_code
    elif isinstance(event, FileUploaded):
        status = "UPLOADED"

    return AuditRow(
        event_id=event.event_id,
        event_type=event.event_type,
        batch_id=getattr(event, "batch_id", None),
        site_id=getattr(event, "site_id", 0),
        vendor_code=vendor_code,
        status=status,
        error_code=error_code,
        duration_ms=duration_ms,
        created_at=event.occurred_at,
    )


class AuditConsumer:
    def __init__(
        self,
        settings: AuditSettings,
        writer: AuditWriter,
        *,
        buffer: AuditBuffer | None = None,
    ) -> None:
        self._settings = settings
        self._writer = writer
        self._buffer = buffer or AuditBuffer(
            size=settings.audit_buffer_size,
            interval_seconds=settings.audit_flush_interval_seconds,
        )
        self._consumer = AIOKafkaConsumer(
            *AUDITED_TOPICS,
            bootstrap_servers=settings.kafka.bootstrap,
            group_id=settings.kafka_consumer_group,
            client_id="audit",
            enable_auto_commit=False,
            auto_offset_reset=settings.kafka.auto_offset_reset,
        )
        self._pending_offsets: dict[TopicPartition, int] = {}
        self._flush_lock = asyncio.Lock()

    async def start(self) -> None:
        await self._writer.ensure_partitions(
            ahead_months=self._settings.analytics_partition_ahead_months
        )
        await self._consumer.start()
        log.info(
            "audit.consumer_started",
            topics=list(AUDITED_TOPICS),
            group=self._settings.kafka_consumer_group,
        )

    async def stop(self) -> None:
        await self._consumer.stop()
        log.info("audit.consumer_stopped")

    async def run(self) -> None:
        flusher = asyncio.create_task(self._flush_loop(), name="audit-flusher")
        try:
            async for message in self._consumer:
                await self._handle(message)
                if len(self._buffer) >= self._settings.audit_buffer_size:
                    await self.flush()
        finally:
            flusher.cancel()
            await asyncio.gather(flusher, return_exceptions=True)
            await self.flush()

    async def _flush_loop(self) -> None:
        while True:
            await asyncio.sleep(self._settings.audit_flush_interval_seconds)
            if len(self._buffer):
                await self.flush()

    async def _handle(self, message: ConsumerRecord) -> None:
        topic = message.topic
        try:
            event = parse_event(topic, message.value)
        except EventSchemaError as exc:
            # Audit has no DLQ of its own: log and keep the pipeline moving.
            log.warning("audit.schema_error", topic=topic, error=str(exc))
            return
        finally:
            self._pending_offsets[TopicPartition(topic, message.partition)] = message.offset + 1

        self._buffer.add(event_to_row(event))

    async def flush(self) -> None:
        async with self._flush_lock:
            if not len(self._buffer):
                return
            rows = self._buffer.drain()
            offsets = self._pending_offsets
            self._pending_offsets = {}
            try:
                await self._writer.flush(rows)
                if offsets:
                    await self._consumer.commit(offsets=offsets)
            except Exception as exc:
                self._buffer.extend(rows)
                for partition, offset in offsets.items():
                    self._pending_offsets[partition] = offset
                log.critical("audit.flush_failed", error=str(exc))
                raise


def _row_debug(row: AuditRow) -> dict[str, Any]:  # pragma: no cover
    return {
        "event_id": str(row.event_id),
        "event_type": row.event_type,
        "batch_id": str(row.batch_id) if row.batch_id else None,
    }
