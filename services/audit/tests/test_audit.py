"""Audit buffer, event mapping and partition-name tests."""

from __future__ import annotations

import datetime as dt
import uuid

from audit.buffer import AuditBuffer, AuditRow
from audit.consumer import event_to_row
from audit.pg_writer import add_months, partition_name
from shared.kafka_schemas import (
    BatchParsed,
    BatchSynced,
    FileUploaded,
    ProductFailed,
    new_event,
)


def make_row() -> AuditRow:
    return AuditRow(
        event_id=uuid.uuid4(),
        event_type="file.uploaded",
        batch_id=uuid.uuid4(),
        site_id=1,
        vendor_code=None,
        status="UPLOADED",
        error_code=None,
        duration_ms=None,
        created_at=dt.datetime.now(dt.UTC),
    )


def test_buffer_flushes_by_size_and_drains() -> None:
    buffer = AuditBuffer(size=3, interval_seconds=60)
    assert not buffer.add(make_row())
    assert not buffer.add(make_row())
    assert buffer.add(make_row())
    assert len(buffer) == 3

    rows = buffer.drain()
    assert len(rows) == 3
    assert len(buffer) == 0


def test_buffer_timer_and_extend() -> None:
    buffer = AuditBuffer(size=10, interval_seconds=5)
    buffer.add(make_row())
    start = buffer._last_flush
    assert not buffer.is_due(start + 1)
    assert buffer.is_due(start + 6)

    rows = buffer.drain()
    buffer.extend(rows)
    assert len(buffer) == 1


def test_event_to_row_mapping() -> None:
    file_event = new_event(
        FileUploaded,
        batch_id=uuid.uuid4(),
        site_id=5,
        source_format="json",
        storage_path="uploads/x.json",
    )
    row = event_to_row(file_event)
    assert row.status == "UPLOADED"
    assert row.vendor_code is None

    failed = new_event(
        ProductFailed,
        batch_id=uuid.uuid4(),
        site_id=5,
        staging_product_id=10,
        vendor_code="SKU-1",
        error_code="validation_error",
        attempts=3,
    )
    failed_row = event_to_row(failed)
    assert failed_row.vendor_code == "SKU-1"
    assert failed_row.status == "FAILED_PERMANENT"
    assert failed_row.error_code == "validation_error"

    parsed = new_event(
        BatchParsed,
        batch_id=uuid.uuid4(),
        site_id=5,
        total_rows=10,
        valid_rows=9,
        invalid_rows=1,
    )
    assert event_to_row(parsed).status == "PARSED"

    synced = new_event(
        BatchSynced,
        batch_id=uuid.uuid4(),
        site_id=5,
        created_count=1,
        updated_count=2,
        failed_count=0,
        duration_ms=123,
    )
    synced_row = event_to_row(synced)
    assert synced_row.duration_ms == 123
    assert synced_row.status is None


def test_partition_names_roll_over_year() -> None:
    assert partition_name(add_months(dt.date(2026, 11, 1), 2)) == "sync_events_2027_01"
    assert add_months(dt.date(2026, 12, 1), 1) == dt.date(2027, 1, 1)
