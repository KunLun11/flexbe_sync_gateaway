"""Тесты схем Kafka-событий (SPEC §5.2, DEVELOPMENT_PLAN §2.3)."""

from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from shared.kafka_schemas import (
    CURRENT_VERSION,
    TOPIC_BATCH_PARSED,
    TOPIC_BATCH_PARSED_DLQ,
    TOPIC_BATCH_SYNCED,
    TOPIC_FILE_UPLOADED,
    TOPIC_FILE_UPLOADED_DLQ,
    TOPIC_PRODUCT_FAILED,
    BatchParsed,
    BatchSynced,
    EventEnvelope,
    EventSchemaError,
    EventTypeMismatch,
    FileUploaded,
    ProductFailed,
    UnsupportedEventVersion,
    event_type_for_topic,
    new_event,
    parse_event,
)

BATCH_ID = uuid4()
FIXED_TS = dt.datetime(2026, 11, 28, 12, 0, 0, 123000, tzinfo=dt.UTC)


def make_file_uploaded(**overrides: Any) -> FileUploaded:
    data: dict[str, Any] = {
        "event_id": uuid4(),
        "occurred_at": FIXED_TS,
        "batch_id": BATCH_ID,
        "site_id": 12345,
        "source_format": "xlsx",
        "storage_path": "uploads/2026/11/3a1b2c3d-products.xlsx",
    }
    data.update(overrides)
    return FileUploaded(**data)


def make_batch_parsed(**overrides: Any) -> BatchParsed:
    data: dict[str, Any] = {
        "event_id": uuid4(),
        "occurred_at": FIXED_TS,
        "batch_id": BATCH_ID,
        "site_id": 12345,
        "total_rows": 500,
        "valid_rows": 498,
        "invalid_rows": 2,
    }
    data.update(overrides)
    return BatchParsed(**data)


def make_batch_synced(**overrides: Any) -> BatchSynced:
    data: dict[str, Any] = {
        "event_id": uuid4(),
        "occurred_at": FIXED_TS,
        "batch_id": BATCH_ID,
        "site_id": 12345,
        "created_count": 450,
        "updated_count": 45,
        "failed_count": 3,
        "duration_ms": 74000,
    }
    data.update(overrides)
    return BatchSynced(**data)


def make_product_failed(**overrides: Any) -> ProductFailed:
    data: dict[str, Any] = {
        "event_id": uuid4(),
        "occurred_at": FIXED_TS,
        "batch_id": BATCH_ID,
        "site_id": 12345,
        "staging_product_id": 12345,
        "vendor_code": "SKU-0042",
        "error_code": "validation_error",
        "error_message": "Flexbe: name is too long (max 512 chars)",
        "attempts": 3,
    }
    data.update(overrides)
    return ProductFailed(**data)


FACTORIES: dict[str, Callable[..., EventEnvelope]] = {
    TOPIC_FILE_UPLOADED: make_file_uploaded,
    TOPIC_BATCH_PARSED: make_batch_parsed,
    TOPIC_BATCH_SYNCED: make_batch_synced,
    TOPIC_PRODUCT_FAILED: make_product_failed,
}


# --- Конверт ---------------------------------------------------------------


def test_new_event_fills_envelope() -> None:
    # occurred_at нормализуется до миллисекунд, поэтому запас в 1 мс.
    before = dt.datetime.now(dt.UTC).replace(microsecond=0)
    event = new_event(
        FileUploaded,
        batch_id=BATCH_ID,
        site_id=12345,
        source_format="json",
        storage_path="uploads/2026/11/batch.json",
    )
    after = dt.datetime.now(dt.UTC) + dt.timedelta(milliseconds=1)

    assert isinstance(event, FileUploaded)
    assert isinstance(event.event_id, UUID)
    assert event.event_type == TOPIC_FILE_UPLOADED
    assert event.version == CURRENT_VERSION
    assert event.occurred_at.tzinfo is not None
    assert before <= event.occurred_at <= after


def test_new_event_generates_unique_ids() -> None:
    first = new_event(make_file_uploaded())
    second = new_event(make_file_uploaded())
    assert first.event_id != second.event_id


def test_new_event_accepts_event_type_name() -> None:
    event = new_event(
        "batch.parsed",
        batch_id=BATCH_ID,
        site_id=1,
        total_rows=1,
        valid_rows=1,
        invalid_rows=0,
    )
    assert isinstance(event, BatchParsed)


def test_new_event_regenerates_envelope_of_instance() -> None:
    event = make_file_uploaded()
    fresh = new_event(event, site_id=999)
    assert isinstance(fresh, FileUploaded)
    assert fresh.event_id != event.event_id
    assert fresh.site_id == 999


def test_new_event_rejects_unknown_event_type() -> None:
    with pytest.raises(EventSchemaError, match="Неизвестный event_type"):
        new_event("unknown.event", batch_id=BATCH_ID)


def test_new_event_rejects_conflicting_event_type() -> None:
    with pytest.raises(EventSchemaError, match="противоречит"):
        new_event(
            "file.uploaded",
            event_type="batch.parsed",
            batch_id=BATCH_ID,
            site_id=1,
            source_format="xlsx",
            storage_path="uploads/x.xlsx",
        )


def test_new_event_reports_invalid_payload() -> None:
    with pytest.raises(EventSchemaError, match="не соответствует схеме"):
        new_event("file.uploaded", batch_id=BATCH_ID, site_id=1)


def test_envelope_is_frozen() -> None:
    event = make_file_uploaded()
    with pytest.raises(ValidationError):
        event.site_id = 1  # type: ignore[misc]


def test_naive_occurred_at_is_treated_as_utc() -> None:
    event = make_file_uploaded(occurred_at=dt.datetime(2026, 11, 28, 12, 0, 0))
    assert event.occurred_at.tzinfo == dt.UTC


def test_occurred_at_serialized_as_iso_utc_with_ms() -> None:
    event = make_file_uploaded(
        occurred_at=dt.datetime(
            2026, 11, 28, 15, 0, 0, 500000, tzinfo=dt.timezone(dt.timedelta(hours=3))
        )
    )
    payload = json.loads(event.to_json())
    assert payload["occurred_at"] == "2026-11-28T12:00:00.500Z"
    assert re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", payload["occurred_at"]
    )


# --- Ключ партиционирования ------------------------------------------------


def test_kafka_key_is_batch_id() -> None:
    assert make_batch_parsed().kafka_key == str(BATCH_ID)


def test_kafka_key_for_product_failed_is_vendor_code() -> None:
    assert make_product_failed().kafka_key == "SKU-0042"


# --- Разбор сообщений ------------------------------------------------------


@pytest.mark.parametrize("topic", list(FACTORIES))
def test_round_trip_from_bytes(topic: str) -> None:
    event = FACTORIES[topic]()
    parsed = parse_event(topic, event.to_json())
    assert type(parsed) is type(event)
    assert parsed == event


def test_round_trip_preserves_time_precision() -> None:
    event = new_event(make_file_uploaded())
    assert parse_event(TOPIC_FILE_UPLOADED, event.to_json()) == event


@pytest.mark.parametrize("topic", list(FACTORIES))
def test_round_trip_from_str_and_dict(topic: str) -> None:
    event = FACTORIES[topic]()
    as_text = event.to_json().decode("utf-8")
    assert parse_event(topic, as_text) == event
    assert parse_event(topic, event.to_dict()) == event


@pytest.mark.parametrize("topic", list(FACTORIES))
def test_dlq_topic_accepts_original_event(topic: str) -> None:
    event = FACTORIES[topic]()
    assert parse_event(topic + ".dlq", event.to_json()) == event


def test_event_type_for_topic_known_and_dlq() -> None:
    assert event_type_for_topic(TOPIC_FILE_UPLOADED) == TOPIC_FILE_UPLOADED
    assert event_type_for_topic(TOPIC_FILE_UPLOADED_DLQ) == TOPIC_FILE_UPLOADED
    assert event_type_for_topic(TOPIC_BATCH_PARSED_DLQ) == TOPIC_BATCH_PARSED


def test_unknown_topic_is_rejected() -> None:
    with pytest.raises(EventSchemaError, match="Неизвестный топик"):
        parse_event("something.else", b"{}")


def test_invalid_json_is_rejected() -> None:
    with pytest.raises(EventSchemaError, match="некорректный JSON"):
        parse_event(TOPIC_FILE_UPLOADED, b"{not json")


def test_non_object_json_is_rejected() -> None:
    with pytest.raises(EventSchemaError, match="ожидался JSON-объект"):
        parse_event(TOPIC_FILE_UPLOADED, b"[1, 2, 3]")


def test_event_type_mismatch_is_rejected() -> None:
    payload = make_file_uploaded().to_json()
    with pytest.raises(EventTypeMismatch, match="event_type"):
        parse_event(TOPIC_BATCH_PARSED, payload)


def test_missing_event_type_is_rejected() -> None:
    payload = make_file_uploaded().to_dict()
    del payload["event_type"]
    with pytest.raises(EventTypeMismatch):
        parse_event(TOPIC_FILE_UPLOADED, payload)


def test_unsupported_version_is_rejected() -> None:
    payload = make_file_uploaded().to_dict()
    payload["version"] = CURRENT_VERSION + 1
    with pytest.raises(UnsupportedEventVersion, match="version"):
        parse_event(TOPIC_FILE_UPLOADED, payload)


def test_missing_version_is_rejected() -> None:
    payload = make_file_uploaded().to_dict()
    del payload["version"]
    with pytest.raises(UnsupportedEventVersion):
        parse_event(TOPIC_FILE_UPLOADED, payload)


def test_missing_field_is_rejected() -> None:
    payload = make_batch_synced().to_dict()
    del payload["duration_ms"]
    with pytest.raises(EventSchemaError, match="не соответствует схеме"):
        parse_event(TOPIC_BATCH_SYNCED, payload)


def test_extra_field_is_rejected() -> None:
    payload = make_batch_synced().to_dict()
    payload["unexpected"] = "value"
    with pytest.raises(EventSchemaError, match="не соответствует схеме"):
        parse_event(TOPIC_BATCH_SYNCED, payload)


def test_all_schema_errors_are_value_errors() -> None:
    assert issubclass(EventSchemaError, ValueError)
    assert issubclass(EventTypeMismatch, EventSchemaError)
    assert issubclass(UnsupportedEventVersion, EventSchemaError)


# --- Ограничения полей -----------------------------------------------------


@pytest.mark.parametrize("source_format", ["csv", "", "XLSX"])
def test_source_format_is_validated(source_format: str) -> None:
    with pytest.raises(ValidationError):
        make_file_uploaded(source_format=source_format)


def test_negative_counts_are_rejected() -> None:
    with pytest.raises(ValidationError):
        make_batch_synced(created_count=-1)


def test_attempts_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        make_product_failed(attempts=0)


def test_batch_id_accepts_string_uuid() -> None:
    payload = make_batch_parsed().to_dict()
    payload["batch_id"] = str(BATCH_ID)
    parsed = parse_event(TOPIC_BATCH_PARSED, payload)
    assert parsed.batch_id == BATCH_ID  # type: ignore[attr-defined]


def test_event_id_parsed_from_string() -> None:
    event_id = uuid4()
    payload = make_file_uploaded().to_dict()
    payload["event_id"] = str(event_id)
    parsed = parse_event(TOPIC_FILE_UPLOADED, payload)
    assert parsed.event_id == event_id
