"""file.uploaded consumer (SPEC §5.3, stage 3.3)."""

from __future__ import annotations

import asyncio
import traceback
from pathlib import Path

from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord
from shared.kafka_schemas import (
    TOPIC_FILE_UPLOADED,
    TOPIC_FILE_UPLOADED_DLQ,
    BatchParsed,
    EventSchemaError,
    FileUploaded,
    new_event,
    parse_event,
)
from shared.logging import get_logger
from shared.messaging import EventPublisher

from parser.config import ParserSettings
from parser.formats import FormatError, get_parser
from parser.validator import ValidationResult, validate_rows
from parser.writer import BatchNotFound, BatchWriter

log = get_logger(__name__)


class ParserConsumer:
    """Sequential consumer: one batch at a time keeps memory and offsets simple.

    Concurrency would require per-partition contiguous-offset tracking; with a
    single 2-CPU host the throughput gain does not justify that complexity.
    """

    def __init__(
        self,
        settings: ParserSettings,
        writer: BatchWriter,
        publisher: EventPublisher,
    ) -> None:
        self._settings = settings
        self._writer = writer
        self._publisher = publisher
        self._consumer = AIOKafkaConsumer(
            TOPIC_FILE_UPLOADED,
            bootstrap_servers=settings.kafka.bootstrap,
            group_id=settings.kafka_consumer_group,
            client_id="parser",
            enable_auto_commit=False,
            auto_offset_reset=settings.kafka.auto_offset_reset,
            max_poll_interval_ms=300_000,
        )

    async def start(self) -> None:
        await self._consumer.start()
        log.info(
            "parser.consumer_started",
            topics=[TOPIC_FILE_UPLOADED],
            group=self._settings.kafka_consumer_group,
        )

    async def stop(self) -> None:
        await self._consumer.stop()
        log.info("parser.consumer_stopped")

    async def run(self) -> None:
        async for message in self._consumer:
            await self.handle(message)

    async def handle(self, message: ConsumerRecord) -> None:
        try:
            event = parse_event(message.topic, message.value)
        except EventSchemaError as exc:
            log.warning("event.schema_error", topic=message.topic, error=str(exc))
            await self._publisher.publish_dlq(
                TOPIC_FILE_UPLOADED_DLQ,
                {
                    "event_type": TOPIC_FILE_UPLOADED,
                    "error_code": type(exc).__name__,
                    "error_message": str(exc),
                    "raw": message.value.decode("utf-8", errors="replace"),
                },
            )
            await self._consumer.commit()
            return

        if not isinstance(event, FileUploaded):
            log.error("event.unexpected_type", event_type=event.event_type)
            await self._consumer.commit()
            return

        await self._process(event)
        await self._consumer.commit()

    async def _process(self, event: FileUploaded) -> None:
        try:
            await self._writer.mark_parsing(event.batch_id)
            source = self._resolve_source(event.storage_path)
            parser = get_parser(event.source_format)
            result = await asyncio.to_thread(self._parse_and_validate, parser, source)

            stored = await self._writer.store(event, result)
            if not stored:
                log.info("batch.inbox_hit", batch_id=str(event.batch_id))
                return

            parsed_event = new_event(
                BatchParsed,
                batch_id=event.batch_id,
                site_id=event.site_id,
                total_rows=result.total_rows,
                valid_rows=len(result.valid),
                invalid_rows=len(result.invalid),
            )
            try:
                await self._publisher.publish(parsed_event)
            except Exception:
                # The DB commit happened but downstream will never see the
                # event: drop the Inbox marker so redelivery reprocesses it.
                await self._writer.forget_processed(event.event_id)
                raise

            log.info(
                "batch.parsed",
                event_id=str(parsed_event.event_id),
                batch_id=str(event.batch_id),
                warnings=result.warning_count,
            )
        except BatchNotFound as exc:
            await self._publish_dlq(event, "batch_not_found", exc)
        except FileNotFoundError as exc:
            await self._fail(event, "file_not_found", exc)
        except FormatError as exc:
            await self._fail(event, "format_error", exc)
        except Exception as exc:  # noqa: BLE001 - never lose the offset silently
            log.error(
                "parser.unexpected_error",
                batch_id=str(event.batch_id),
                error=str(exc),
                traceback=traceback.format_exc(),
            )
            await self._fail(event, "internal_error", exc)

    def _parse_and_validate(self, parser, source: Path) -> ValidationResult:
        return validate_rows(
            parser(source),
            max_rows=self._settings.parser_max_rows,
        )

    async def _fail(self, event: FileUploaded, code: str, exc: Exception) -> None:
        log.error(
            "batch.parse_failed",
            batch_id=str(event.batch_id),
            error_code=code,
            error=str(exc),
        )
        await self._writer.mark_failed(event.batch_id, f"{code}: {exc}")
        await self._publish_dlq(event, code, exc)

    async def _publish_dlq(self, event: FileUploaded, code: str, exc: Exception) -> None:
        payload = {
            **event.to_dict(),
            "error_code": code,
            "error_message": str(exc)[:2000],
            "traceback": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[
                :8000
            ],
        }
        await self._publisher.publish_dlq(
            TOPIC_FILE_UPLOADED_DLQ, payload, batch_id=str(event.batch_id)
        )

    def _resolve_source(self, storage_path: str) -> Path:
        root = Path(self._settings.uploads_root).resolve()
        candidate = (root / storage_path).resolve()
        if root != candidate and root not in candidate.parents:
            raise FileNotFoundError(f"Некорректный путь {storage_path!r}")
        if not candidate.is_file():
            raise FileNotFoundError(f"Файл не найден: {storage_path}")
        return candidate
