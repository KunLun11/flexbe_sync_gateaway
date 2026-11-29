"""COPY writer for the partitioned ``analytics.sync_events`` table."""

from __future__ import annotations

import asyncio
import datetime as dt

import asyncpg
from shared.logging import get_logger

from audit.buffer import AuditRow

log = get_logger(__name__)

COLUMNS = (
    "event_id",
    "event_type",
    "batch_id",
    "site_id",
    "vendor_code",
    "status",
    "error_code",
    "duration_ms",
    "created_at",
)

RETRY_DELAYS = (1.0, 5.0, 15.0)


def _month_start(value: dt.date) -> dt.date:
    return value.replace(day=1)


def add_months(value: dt.date, months: int) -> dt.date:
    year = value.year + (value.month - 1 + months) // 12
    month = (value.month - 1 + months) % 12 + 1
    return dt.date(year, month, 1)


def partition_name(month: dt.date) -> str:
    return f"sync_events_{month:%Y_%m}"


class AuditWriter:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def ensure_partition(self, month: dt.date) -> None:
        start = _month_start(month)
        end = add_months(start, 1)
        name = partition_name(start)
        sql = (
            f'CREATE TABLE IF NOT EXISTS analytics."{name}" '
            "PARTITION OF analytics.sync_events "
            f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
        )
        await self._pool.execute(sql)
        log.info("analytics.partition_ensured", partition=name)

    async def ensure_partitions(self, *, ahead_months: int) -> None:
        current = _month_start(dt.date.today())
        for offset in range(-1, ahead_months + 1):
            await self.ensure_partition(add_months(current, offset))

    async def flush(self, rows: list[AuditRow]) -> None:
        if not rows:
            return
        records = [
            (
                row.event_id,
                row.event_type,
                row.batch_id,
                row.site_id,
                row.vendor_code,
                row.status,
                row.error_code,
                row.duration_ms,
                row.created_at,
            )
            for row in rows
        ]

        last_error: Exception | None = None
        for delay in (0.0, *RETRY_DELAYS):
            if delay:
                await asyncio.sleep(delay)
            try:
                async with self._pool.acquire() as connection:
                    await connection.copy_records_to_table(
                        "sync_events",
                        schema_name="analytics",
                        columns=list(COLUMNS),
                        records=records,
                    )
                log.info("analytics.flushed", rows=len(records))
                return
            except asyncpg.PostgresError as exc:
                last_error = exc
                if "no partition of relation" not in str(exc):
                    raise
                log.warning("analytics.partition_missing", error=str(exc))
                months = {_month_start(row.created_at.date()) for row in rows}
                for month in months:
                    await self.ensure_partition(month)

        raise RuntimeError(f"Не удалось записать аудит после повторов: {last_error}")
