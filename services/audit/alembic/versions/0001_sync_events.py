"""Partitioned ``analytics.sync_events`` + daily view (SPEC §4.4).

Revision ID: 0001_sync_events
Revises:
Create Date: 2026-11-29
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Sequence

from alembic import op

revision: str = "0001_sync_events"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMA = "analytics"
PARENT = f"{SCHEMA}.sync_events"


def _add_months(value: dt.date, months: int) -> dt.date:
    year = value.year + (value.month - 1 + months) // 12
    month = (value.month - 1 + months) % 12 + 1
    return dt.date(year, month, 1)


def _create_partition(month: dt.date) -> None:
    start = month.replace(day=1)
    end = _add_months(start, 1)
    name = f"sync_events_{start:%Y_%m}"
    op.execute(
        f'CREATE TABLE IF NOT EXISTS {SCHEMA}."{name}" '
        f"PARTITION OF {PARENT} "
        f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
    )


def upgrade() -> None:
    op.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    op.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {PARENT} (
            event_id   UUID NOT NULL,
            event_type TEXT NOT NULL,
            batch_id   UUID,
            site_id    BIGINT NOT NULL,
            vendor_code TEXT,
            status     TEXT,
            error_code TEXT,
            duration_ms INT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        ) PARTITION BY RANGE (created_at)
        """
    )

    current = dt.date.today().replace(day=1)
    for offset in range(-1, 3):  # previous month .. +2 months
        _create_partition(_add_months(current, offset))

    op.execute(
        f"CREATE INDEX IF NOT EXISTS ix_sync_events_site_time "
        f"ON {PARENT} (site_id, created_at, event_type)"
    )
    op.execute(f"CREATE INDEX IF NOT EXISTS ix_sync_events_batch ON {PARENT} (batch_id)")
    op.execute(
        f"CREATE INDEX IF NOT EXISTS ix_sync_events_vendor "
        f"ON {PARENT} (vendor_code) WHERE vendor_code IS NOT NULL"
    )
    op.execute(
        f"""
        CREATE OR REPLACE VIEW {SCHEMA}.sync_events_daily AS
        SELECT
            site_id,
            date_trunc('day', created_at)::date AS day,
            event_type,
            status,
            count(*)              AS cnt,
            sum(duration_ms)      AS total_duration_ms,
            avg(duration_ms)::int AS avg_duration_ms
        FROM {PARENT}
        GROUP BY site_id, day, event_type, status
        """
    )


def downgrade() -> None:
    """Dev-only: drops the whole analytics schema (audit data included)."""
    op.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
