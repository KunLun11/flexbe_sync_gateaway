"""Staging writer: Inbox + COPY + batch status in one transaction."""

from __future__ import annotations

import datetime as dt
import itertools
import json
from collections.abc import Iterable, Iterator
from typing import Any
from uuid import UUID

import asyncpg
from shared.kafka_schemas import FileUploaded
from shared.logging import get_logger

from parser.validator import InvalidRow, ProductRow, ValidationResult

log = get_logger(__name__)

STAGING_COLUMNS = (
    "batch_id",
    "row_number",
    "vendor_code",
    "name",
    "description",
    "price",
    "quantity",
    "category_name",
    "raw_data",
    "status",
    "attempt_count",
    "error_code",
    "error_message",
    "updated_at",
)

PROCESSED_SQL = (
    "INSERT INTO parser.processed_events (event_id, event_type) "
    "VALUES ($1, $2) ON CONFLICT (event_id) DO NOTHING RETURNING event_id"
)


class BatchNotFound(RuntimeError):
    """The batch referenced by an event does not exist."""


def _chunks(records: Iterable[tuple[Any, ...]], size: int) -> Iterator[list[tuple[Any, ...]]]:
    iterator = iter(records)
    while chunk := list(itertools.islice(iterator, size)):
        yield chunk


class BatchWriter:
    """All PostgreSQL writes for the parser service."""

    def __init__(self, pool: asyncpg.Pool, *, chunk_size: int = 5_000) -> None:
        self._pool = pool
        self._chunk_size = chunk_size

    async def mark_parsing(self, batch_id: UUID) -> None:
        await self._pool.execute(
            "UPDATE ingestion.upload_batches SET status = 'PARSING' "
            "WHERE id = $1 AND status IN ('UPLOADED', 'PARSING_FAILED')",
            batch_id,
        )

    async def mark_failed(self, batch_id: UUID, error_message: str) -> None:
        await self._pool.execute(
            "UPDATE ingestion.upload_batches "
            "SET status = 'PARSING_FAILED', error_message = $2, parsed_at = now() "
            "WHERE id = $1",
            batch_id,
            error_message[:2000],
        )

    async def forget_processed(self, event_id: UUID) -> None:
        """Remove the Inbox marker so a failed publish is retried on redelivery."""
        await self._pool.execute(
            "DELETE FROM parser.processed_events WHERE event_id = $1", event_id
        )

    async def store(self, event: FileUploaded, result: ValidationResult) -> bool:
        """Persist a parsed batch.

        Returns ``False`` when the event was already processed (Inbox hit).
        Raises :class:`BatchNotFound` when the batch row is missing.
        """
        now = dt.datetime.now(dt.UTC)
        records = list(self._records(event, result, now))

        async with self._pool.acquire() as connection, connection.transaction():
            inserted = await connection.fetchval(PROCESSED_SQL, event.event_id, event.event_type)
            if inserted is None:
                return False

            await connection.execute(
                "DELETE FROM ingestion.staging_products WHERE batch_id = $1",
                event.batch_id,
            )
            for chunk in _chunks(records, self._chunk_size):
                await connection.copy_records_to_table(
                    "staging_products",
                    schema_name="ingestion",
                    columns=list(STAGING_COLUMNS),
                    records=chunk,
                )

            command = await connection.execute(
                "UPDATE ingestion.upload_batches "
                "SET status = 'PARSED', total_rows = $2, valid_rows = $3, "
                "invalid_rows = $4, parsed_at = $5, error_message = NULL "
                "WHERE id = $1",
                event.batch_id,
                result.total_rows,
                len(result.valid),
                len(result.invalid),
                now,
            )
            if command.endswith("0"):
                raise BatchNotFound(str(event.batch_id))

        log.info(
            "batch.stored",
            batch_id=str(event.batch_id),
            total_rows=result.total_rows,
            valid_rows=len(result.valid),
            invalid_rows=len(result.invalid),
        )
        return True

    @staticmethod
    def _records(
        event: FileUploaded, result: ValidationResult, now: dt.datetime
    ) -> Iterator[tuple[Any, ...]]:
        for row in result.valid:
            yield _record(event, row, now)
        for invalid in result.invalid:
            yield _record_invalid(event, invalid, now)


def _record(event: FileUploaded, row: ProductRow, now: dt.datetime) -> tuple[Any, ...]:
    return (
        event.batch_id,
        row.row_number,
        row.vendor_code,
        row.name,
        row.description,
        row.price,
        row.quantity,
        row.category_name,
        json.dumps(row.raw_data, ensure_ascii=False, default=str),
        "PENDING",
        0,
        None,
        None,
        now,
    )


def _record_invalid(event: FileUploaded, row: InvalidRow, now: dt.datetime) -> tuple[Any, ...]:
    return (
        event.batch_id,
        row.row_number,
        row.vendor_code,
        row.name,
        row.description,
        row.price,
        row.quantity,
        row.category_name,
        json.dumps(row.raw_data, ensure_ascii=False, default=str),
        "FAILED_PERMANENT",
        0,
        "invalid_row",
        row.error_message,
        now,
    )
