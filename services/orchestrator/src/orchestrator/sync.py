"""Synchronisation engine: staging rows → Flexbe → staging/map updates."""

from __future__ import annotations

import decimal
import time
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg
from shared.kafka_schemas import (
    BatchParsed,
    BatchSynced,
    ProductFailed,
    new_event,
)
from shared.logging import get_logger
from shared.messaging import EventPublisher

from orchestrator.batcher import chunked
from orchestrator.categories_cache import CategoriesCache
from orchestrator.config import OrchestratorSettings
from orchestrator.flexbe_client import (
    FlexbeAuthError,
    FlexbeError,
    FlexbeGateway,
    FlexbeNetworkError,
    FlexbeRateLimitError,
    FlexbeServerError,
    UpsertResult,
)

log = get_logger(__name__)

RETRYABLE_ERRORS = (
    FlexbeNetworkError,
    FlexbeServerError,
    FlexbeRateLimitError,
)

INVALID_ERROR_CODE = "invalid_row"


@dataclass(slots=True)
class StagingRow:
    id: int
    vendor_code: str
    name: str
    description: str | None
    price: decimal.Decimal | None
    quantity: int | None
    category_name: str | None
    attempt_count: int
    status: str
    flexbe_product_id: int | None = None
    error_code: str | None = None
    error_message: str | None = None


@dataclass(slots=True)
class SyncSummary:
    batch_id: UUID
    status: str
    created: int
    updated: int
    failed: int
    duration_ms: int

    def as_event(self, site_id: int) -> BatchSynced:
        return new_event(
            BatchSynced,
            batch_id=self.batch_id,
            site_id=site_id,
            created_count=self.created,
            updated_count=self.updated,
            failed_count=self.failed,
            duration_ms=self.duration_ms,
        )


def build_payload(
    row: StagingRow,
    *,
    category_id: int | None,
    existing_id: int | None,
    price_multiplier: float,
) -> dict[str, Any]:
    """Map a staging row to the Flexbe product payload (SPEC §8.2)."""
    variant: dict[str, Any] = {
        "vendorCode": row.vendor_code,
        "quantity": row.quantity if row.quantity is not None else 0,
    }
    if row.price is not None:
        variant["price"] = float(row.price * decimal.Decimal(str(price_multiplier)))

    payload: dict[str, Any] = {"name": row.name, "variants": [variant]}
    if row.description:
        payload["description"] = row.description
    if category_id is not None:
        payload["categoryIds"] = [category_id]
    if existing_id is not None:
        payload["id"] = existing_id
    return payload


class SyncEngine:
    def __init__(
        self,
        pool: asyncpg.Pool,
        client: FlexbeGateway,
        categories: CategoriesCache,
        publisher: EventPublisher,
        settings: OrchestratorSettings,
    ) -> None:
        self._pool = pool
        self._client = client
        self._categories = categories
        self._publisher = publisher
        self._settings = settings

    # ------------------------------------------------------------------ #
    # public
    # ------------------------------------------------------------------ #

    async def handle(self, event: BatchParsed) -> SyncSummary | None:
        if await self._already_processed(event.event_id):
            log.info("batch.inbox_hit", batch_id=str(event.batch_id))
            return None

        started = time.monotonic()
        await self._mark_syncing(event.batch_id)
        rows = await self._load_products(event.batch_id)
        sync_map = await self._load_sync_map(event.site_id, [row.vendor_code for row in rows])

        created = 0
        updated = 0
        try:
            for attempt in range(1, self._settings.flexbe_max_attempts + 1):
                pending = [row for row in rows if row.status in ("PENDING", "FAILED")]
                if not pending:
                    break
                log.info(
                    "batch.sync_attempt",
                    batch_id=str(event.batch_id),
                    attempt=attempt,
                    pending=len(pending),
                )
                for chunk in chunked(pending, self._settings.orch_batch_size):
                    chunk_result = await self._sync_chunk(event, chunk, sync_map, attempt)
                    created += chunk_result.created
                    updated += chunk_result.updated
        except FlexbeAuthError as exc:
            await self._abort_batch(event, "auth_error", str(exc))
            raise
        except FlexbeError as exc:
            log.error(
                "batch.sync_failed",
                batch_id=str(event.batch_id),
                code=exc.code,
                error=str(exc),
            )
            await self._abort_batch(event, exc.code, str(exc))
            return None

        failures = [
            row
            for row in rows
            if row.status == "FAILED_PERMANENT" and row.error_code != INVALID_ERROR_CODE
        ]
        for row in failures:
            await self._publisher.publish(self._product_failed_event(event, row))

        duration_ms = int((time.monotonic() - started) * 1000)
        summary = await self._finalize(event, created, updated, duration_ms)
        if summary is None:
            return None

        log.info(
            "batch.synced",
            batch_id=str(event.batch_id),
            status=summary.status,
            created=summary.created,
            updated=summary.updated,
            failed=summary.failed,
            duration_ms=summary.duration_ms,
        )
        try:
            await self._publisher.publish(summary.as_event(event.site_id))
        except Exception:
            # Downstream must still learn about this run: drop the Inbox marker
            # so a redelivered ``batch.parsed`` republishes ``batch.synced``.
            await self.forget_processed(event.event_id)
            raise
        return summary

    # ------------------------------------------------------------------ #
    # chunk processing
    # ------------------------------------------------------------------ #

    async def _sync_chunk(
        self,
        event: BatchParsed,
        chunk: list[StagingRow],
        sync_map: dict[str, int],
        attempt: int,
    ) -> _ChunkResult:
        started = time.monotonic()
        items: list[dict[str, Any]] = []
        indexed: list[StagingRow] = []
        category_failures: list[StagingRow] = []

        for row in chunk:
            category_id = await self._categories.resolve(event.site_id, row.category_name)
            if row.category_name and category_id is None:
                self._mark_failure(
                    row,
                    code="category_not_found",
                    message=f"Категория {row.category_name!r} не найдена",
                    permanent=True,
                )
                category_failures.append(row)
                continue
            items.append(
                build_payload(
                    row,
                    category_id=category_id,
                    existing_id=sync_map.get(row.vendor_code),
                    price_multiplier=self._settings.flexbe_price_multiplier,
                )
            )
            indexed.append(row)

        result = _ChunkResult()
        duration_ms = int((time.monotonic() - started) * 1000)

        if items:
            try:
                response = await self._client.upsert_batch(event.site_id, items)
            except FlexbeAuthError:
                raise
            except RETRYABLE_ERRORS as exc:
                log.warning(
                    "flexbe.chunk_failed",
                    batch_id=str(event.batch_id),
                    error=str(exc),
                    code=exc.code,
                )
                for row in indexed:
                    self._retry_or_fail(row, code=exc.code, message=str(exc))
                await self._persist(event, indexed, attempt, duration_ms, http_status=None)
                if category_failures:
                    await self._persist(
                        event,
                        category_failures,
                        attempt,
                        duration_ms,
                        http_status=None,
                    )
                return result

            result = self._apply_response(response, indexed, sync_map)
            await self._persist(event, indexed, attempt, duration_ms, http_status=200)

        if category_failures:
            await self._persist(event, category_failures, attempt, duration_ms, http_status=None)
        return result

    def _apply_response(
        self,
        response: UpsertResult,
        indexed: list[StagingRow],
        sync_map: dict[str, int],
    ) -> _ChunkResult:
        result = _ChunkResult()
        for index, row in enumerate(indexed):
            if index in response.created:
                identifier = response.created[index]
                self._mark_synced(row, identifier)
                sync_map[row.vendor_code] = identifier
                result.created += 1
            elif index in response.updated:
                identifier = response.updated[index]
                self._mark_synced(row, identifier)
                sync_map[row.vendor_code] = identifier
                result.updated += 1
            else:
                message = response.errors.get(index, "Flexbe не вернул результат")
                self._retry_or_fail(row, code="validation_error", message=message)
        return result

    def _mark_synced(self, row: StagingRow, identifier: int) -> None:
        row.status = "SYNCED"
        row.flexbe_product_id = identifier
        row.attempt_count += 1
        row.error_code = None
        row.error_message = None

    def _retry_or_fail(self, row: StagingRow, *, code: str, message: str) -> None:
        row.attempt_count += 1
        permanent = row.attempt_count >= self._settings.flexbe_max_attempts
        self._mark_failure(row, code=code, message=message, permanent=permanent)

    def _mark_failure(self, row: StagingRow, *, code: str, message: str, permanent: bool) -> None:
        row.status = "FAILED_PERMANENT" if permanent else "PENDING"
        row.error_code = code
        row.error_message = message[:2000]

    # ------------------------------------------------------------------ #
    # persistence
    # ------------------------------------------------------------------ #

    async def _persist(
        self,
        event: BatchParsed,
        rows: list[StagingRow],
        attempt: int,
        duration_ms: int,
        *,
        http_status: int | None,
    ) -> None:
        if not rows:
            return
        updates = [
            (
                row.id,
                row.status,
                row.flexbe_product_id,
                row.attempt_count,
                row.error_code,
                row.error_message,
            )
            for row in rows
        ]
        map_rows = [
            (row.vendor_code, event.site_id, row.flexbe_product_id)
            for row in rows
            if row.status == "SYNCED" and row.flexbe_product_id is not None
        ]
        attempts = [
            (
                event.batch_id,
                row.id,
                attempt,
                http_status,
                row.error_code,
                row.error_message,
                duration_ms,
            )
            for row in rows
        ]

        async with self._pool.acquire() as connection, connection.transaction():
            if updates:
                await connection.executemany(
                    "UPDATE ingestion.staging_products SET status = $2, "
                    "flexbe_product_id = $3, attempt_count = $4, "
                    "error_code = $5, error_message = $6, updated_at = now() "
                    "WHERE id = $1",
                    updates,
                )
            if map_rows:
                await connection.executemany(
                    "INSERT INTO orchestrator.product_sync_map "
                    "(vendor_code, site_id, flexbe_product_id, last_synced_at) "
                    "VALUES ($1, $2, $3, now()) "
                    "ON CONFLICT (site_id, vendor_code) DO UPDATE "
                    "SET flexbe_product_id = EXCLUDED.flexbe_product_id, "
                    "last_synced_at = now()",
                    map_rows,
                )
            if attempts:
                await connection.executemany(
                    "INSERT INTO orchestrator.sync_attempts "
                    "(batch_id, staging_product_id, attempt_number, http_status, "
                    "error_code, error_message, duration_ms) "
                    "VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    attempts,
                )

    async def _finalize(
        self,
        event: BatchParsed,
        created: int,
        updated: int,
        duration_ms: int,
    ) -> SyncSummary | None:
        async with self._pool.acquire() as connection, connection.transaction():
            inserted = await connection.fetchval(
                "INSERT INTO orchestrator.processed_events "
                "(event_id, event_type) VALUES ($1, $2) "
                "ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                event.event_id,
                event.event_type,
            )
            if inserted is None:
                return None

            counts = {
                record["status"]: record["cnt"]
                for record in await connection.fetch(
                    "SELECT status, count(*) AS cnt "
                    "FROM ingestion.staging_products "
                    "WHERE batch_id = $1 GROUP BY status",
                    event.batch_id,
                )
            }
            invalid_excluded = await connection.fetchval(
                "SELECT count(*) FROM ingestion.staging_products "
                "WHERE batch_id = $1 AND status = 'FAILED_PERMANENT' "
                "AND error_code IS DISTINCT FROM $2",
                event.batch_id,
                INVALID_ERROR_CODE,
            )
            failed = int(invalid_excluded or 0)
            synced = int(counts.get("SYNCED", 0))
            pending = int(counts.get("PENDING", 0)) + int(counts.get("FAILED", 0))
            valid_total = synced + failed + pending
            ratio = (failed / valid_total) if valid_total else 0.0
            status = "FAILED" if ratio > self._settings.orch_failed_threshold else "COMPLETED"

            await connection.execute(
                "UPDATE ingestion.upload_batches "
                "SET status = $2, created_count = $3, updated_count = $4, "
                "failed_count = $5, completed_at = now(), error_message = NULL "
                "WHERE id = $1",
                event.batch_id,
                status,
                created,
                updated,
                failed,
            )

        return SyncSummary(
            batch_id=event.batch_id,
            status=status,
            created=created,
            updated=updated,
            failed=failed,
            duration_ms=duration_ms,
        )

    async def _abort_batch(self, event: BatchParsed, code: str, message: str) -> None:
        """Persist a terminal failure instead of crashing and leaving SYNCING behind."""
        text = message[:2000]
        async with self._pool.acquire() as connection, connection.transaction():
            await connection.execute(
                "UPDATE ingestion.staging_products SET status = 'FAILED', "
                "error_code = COALESCE(error_code, $2), "
                "error_message = COALESCE(error_message, $3), updated_at = now() "
                "WHERE batch_id = $1 AND status <> 'SYNCED' "
                "AND error_code IS DISTINCT FROM $4",
                event.batch_id,
                code,
                text,
                INVALID_ERROR_CODE,
            )
            await connection.execute(
                "UPDATE ingestion.upload_batches SET status = 'FAILED', "
                "error_message = $2, completed_at = now(), "
                "failed_count = ("
                "SELECT count(*) FROM ingestion.staging_products "
                "WHERE batch_id = $1 AND status = 'FAILED' "
                "AND error_code IS DISTINCT FROM $3"
                ") WHERE id = $1",
                event.batch_id,
                text,
                INVALID_ERROR_CODE,
            )

    async def _mark_syncing(self, batch_id: UUID) -> None:
        await self._pool.execute(
            "UPDATE ingestion.upload_batches SET status = 'SYNCING' "
            "WHERE id = $1 AND status IN ('PARSED', 'COMPLETED', 'FAILED')",
            batch_id,
        )

    async def _already_processed(self, event_id: UUID) -> bool:
        found = await self._pool.fetchval(
            "SELECT 1 FROM orchestrator.processed_events WHERE event_id = $1",
            event_id,
        )
        return found is not None

    async def forget_processed(self, event_id: UUID) -> None:
        await self._pool.execute(
            "DELETE FROM orchestrator.processed_events WHERE event_id = $1",
            event_id,
        )

    async def _load_products(self, batch_id: UUID) -> list[StagingRow]:
        records = await self._pool.fetch(
            "SELECT id, vendor_code, name, description, price, quantity, "
            "category_name, attempt_count, status, flexbe_product_id, "
            "error_code, error_message "
            "FROM ingestion.staging_products "
            "WHERE batch_id = $1 AND status <> 'SYNCED' "
            "AND error_code IS DISTINCT FROM $2 "
            "ORDER BY id",
            batch_id,
            INVALID_ERROR_CODE,
        )
        return [
            StagingRow(
                id=record["id"],
                vendor_code=record["vendor_code"],
                name=record["name"],
                description=record["description"],
                price=record["price"],
                quantity=record["quantity"],
                category_name=record["category_name"],
                attempt_count=record["attempt_count"],
                status=record["status"],
                flexbe_product_id=record["flexbe_product_id"],
                error_code=record["error_code"],
                error_message=record["error_message"],
            )
            for record in records
        ]

    async def _load_sync_map(self, site_id: int, vendor_codes: list[str]) -> dict[str, int]:
        if not vendor_codes:
            return {}
        records = await self._pool.fetch(
            "SELECT vendor_code, flexbe_product_id "
            "FROM orchestrator.product_sync_map "
            "WHERE site_id = $1 AND vendor_code = ANY($2::text[])",
            site_id,
            vendor_codes,
        )
        return {record["vendor_code"]: record["flexbe_product_id"] for record in records}

    @staticmethod
    def _product_failed_event(event: BatchParsed, row: StagingRow) -> ProductFailed:
        return new_event(
            ProductFailed,
            batch_id=event.batch_id,
            site_id=event.site_id,
            staging_product_id=row.id,
            vendor_code=row.vendor_code,
            error_code=row.error_code or "unknown_error",
            error_message=row.error_message,
            attempts=max(row.attempt_count, 1),
        )


@dataclass(slots=True)
class _ChunkResult:
    created: int = 0
    updated: int = 0


__all__ = [
    "StagingRow",
    "SyncEngine",
    "SyncSummary",
    "build_payload",
]
