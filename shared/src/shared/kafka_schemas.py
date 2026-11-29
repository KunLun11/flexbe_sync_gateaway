"""Схемы Kafka-событий Flexbe Product Sync Gateway (SPEC §5.1–§5.2).

Это единственное место, где описаны форматы сообщений между сервисами:

* :class:`EventEnvelope` — общий конверт (``event_id``, ``event_type``,
  ``occurred_at``, ``version``);
* по одной модели на каждый боевой топик: :class:`FileUploaded`,
  :class:`BatchParsed`, :class:`BatchSynced`, :class:`ProductFailed`;
* :func:`new_event` — создание события продюсером;
* :func:`parse_event` — разбор и валидация сообщения консьюмером.

Пример публикации и чтения::

    from shared.kafka_schemas import (
        TOPIC_FILE_UPLOADED,
        FileUploaded,
        new_event,
        parse_event,
    )

    event = new_event(
        FileUploaded,
        batch_id=batch_id,
        site_id=12345,
        source_format="xlsx",
        storage_path="uploads/2026/11/3a1b2c3d-products.xlsx",
    )
    producer.send(TOPIC_FILE_UPLOADED, key=event.kafka_key, value=event.to_json())

    event = parse_event(topic, raw_bytes)  # EventSchemaError при несовпадении
"""

from __future__ import annotations

import datetime as dt
import json
from types import MappingProxyType
from typing import Any, Final, Literal
from uuid import UUID, uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_serializer,
    field_validator,
)

from shared.logging import get_logger

log = get_logger(__name__)

# Топики 

TOPIC_FILE_UPLOADED: Final = "file.uploaded"
TOPIC_BATCH_PARSED: Final = "batch.parsed"
TOPIC_BATCH_SYNCED: Final = "batch.synced"
TOPIC_PRODUCT_FAILED: Final = "product.failed"

TOPIC_FILE_UPLOADED_DLQ: Final = "file.uploaded.dlq"
TOPIC_BATCH_PARSED_DLQ: Final = "batch.parsed.dlq"

# Суффикс DLQ-топиков. Сообщение в DLQ сохраняет ``event_type`` исходного топика.
DLQ_SUFFIX: Final = ".dlq"

# Текущая версия всех событий. Консьюмеры отвергают всё, что не равно ей.
CURRENT_VERSION: Final = 1

EventType = Literal["file.uploaded", "batch.parsed", "batch.synced", "product.failed"]


def utc_now() -> dt.datetime:
    """Текущее время в UTC с явной таймзоной."""
    return dt.datetime.now(dt.UTC)


# Ошибки


class EventSchemaError(ValueError):
    """Сообщение не соответствует ожидаемой схеме события.

    Консьюмеры трактуют эту ошибку как «событие нельзя обработать» и
    отправляют исходный payload в DLQ, не зацикливая offset.
    """


class EventTypeMismatch(EventSchemaError):
    """``event_type`` в конверте не совпадает с топиком."""


class UnsupportedEventVersion(EventSchemaError):
    """Версия события не поддерживается текущим кодом."""


# Конверт


class EventEnvelope(BaseModel):
    """Общий конверт события (SPEC §5.2).

    Конверт неизменяем (``frozen=True``), а лишние поля запрещены
    (``extra="forbid"``): опечатка в имени поля не должна «терять» данные.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_type: EventType
    event_id: UUID = Field(default_factory=uuid4)
    occurred_at: dt.datetime = Field(default_factory=utc_now)
    version: int = Field(default=CURRENT_VERSION, ge=1)

    @field_validator("occurred_at")
    @classmethod
    def _occurred_at_to_utc(cls, value: dt.datetime) -> dt.datetime:
        """Приводит время к aware-UTC и отбрасывает доли ниже миллисекунды.

        Точность согласована с :meth:`_serialize_occurred_at`, поэтому
        ``parse_event(topic, event.to_json()) == event`` для любого события.
        """
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.UTC)
        else:
            value = value.astimezone(dt.UTC)
        return value.replace(microsecond=value.microsecond // 1000 * 1000)

    @field_serializer("occurred_at", when_used="json")
    def _serialize_occurred_at(self, value: dt.datetime) -> str:
        """ISO 8601 в UTC с миллисекундами: ``2026-11-28T12:00:00.000Z``."""
        return (
            value.astimezone(dt.UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )

    @property
    def kafka_key(self) -> str | None:
        """Ключ партиционирования по умолчанию.

        Почти для всех событий это ``batch_id`` (порядок внутри батча);
        :class:`ProductFailed` переопределяет ключ на ``vendor_code``.
        """
        batch_id = getattr(self, "batch_id", None)
        return None if batch_id is None else str(batch_id)

    def to_json(self) -> bytes:
        """Готовое значение для ``producer.send(value=...)``."""
        return self.model_dump_json().encode("utf-8")

    def to_dict(self) -> dict[str, Any]:
        """JSON-совместимый словарь (для логов и тестов)."""
        return self.model_dump(mode="json")


# События 


class FileUploaded(EventEnvelope):
    """``file.uploaded`` — Django принял файл и сохранил его на диск."""

    event_type: Literal["file.uploaded"] = TOPIC_FILE_UPLOADED

    batch_id: UUID
    site_id: int
    source_format: Literal["xlsx", "json"]
    storage_path: str = Field(min_length=1)


class BatchParsed(EventEnvelope):
    """``batch.parsed`` — parser разложил файл по ``staging_products``."""

    event_type: Literal["batch.parsed"] = TOPIC_BATCH_PARSED

    batch_id: UUID
    site_id: int
    total_rows: int = Field(ge=0)
    valid_rows: int = Field(ge=0)
    invalid_rows: int = Field(ge=0)
    status: Literal["PARSED"] = "PARSED"


class BatchSynced(EventEnvelope):
    """``batch.synced`` — orchestrator закончил синхронизацию батча."""

    event_type: Literal["batch.synced"] = TOPIC_BATCH_SYNCED

    batch_id: UUID
    site_id: int
    created_count: int = Field(ge=0)
    updated_count: int = Field(ge=0)
    failed_count: int = Field(ge=0)
    duration_ms: int = Field(ge=0)


class ProductFailed(EventEnvelope):
    """``product.failed`` — товар не удалось синхронизировать после ретраев."""

    event_type: Literal["product.failed"] = TOPIC_PRODUCT_FAILED

    batch_id: UUID
    site_id: int
    staging_product_id: int = Field(ge=1)
    vendor_code: str = Field(min_length=1)
    error_code: str = Field(min_length=1)
    error_message: str | None = None
    attempts: int = Field(ge=1)

    @property
    def kafka_key(self) -> str:
        """Партиционируем по ``vendor_code``, чтобы повторы шли по порядку."""
        return self.vendor_code


#: Реестр «event_type → модель». Имя события совпадает с именем топика.
EVENT_MODELS: MappingProxyType[str, type[EventEnvelope]] = MappingProxyType(
    {
        TOPIC_FILE_UPLOADED: FileUploaded,
        TOPIC_BATCH_PARSED: BatchParsed,
        TOPIC_BATCH_SYNCED: BatchSynced,
        TOPIC_PRODUCT_FAILED: ProductFailed,
    }
)


def event_type_for_topic(topic: str) -> str:
    """Возвращает событие, которое обязано лежать в топике.

    DLQ-топик ``<topic>.dlq`` содержит исходный конверт, поэтому для него
    ожидается тот же ``event_type``, что и у основного топика.

    :raises EventSchemaError: если топик неизвестен.
    """
    base = topic.removesuffix(DLQ_SUFFIX)
    if base not in EVENT_MODELS:
        known = ", ".join(sorted(EVENT_MODELS))
        raise EventSchemaError(
            f"Неизвестный топик {topic!r}; ожидается один из: {known}"
        )
    return base


def new_event(
    event: str | type[EventEnvelope] | EventEnvelope,
    /,
    **payload: Any,
) -> EventEnvelope:
    """Создаёт событие с новыми ``event_id`` и ``occurred_at`` (UTC).

    Первый аргумент — имя события, класс модели или готовый экземпляр,
    у которого нужно перегенерировать конверт.

    :raises EventSchemaError: неизвестный ``event_type`` или невалидные поля.
    """
    if isinstance(event, EventEnvelope):
        event_type: str = event.event_type
        payload = {**event.model_dump(), **payload}
    elif isinstance(event, str):
        event_type = event
    elif isinstance(event, type) and issubclass(event, EventEnvelope):
        event_type = _event_type_of(event)
    else:  # pragma: no cover - защита от неверного типа аргумента
        raise EventSchemaError(
            f"Ожидалось имя события или модель, получено {type(event).__name__}"
        )

    model = EVENT_MODELS.get(event_type)
    if model is None:
        known = ", ".join(sorted(EVENT_MODELS))
        raise EventSchemaError(
            f"Неизвестный event_type {event_type!r}; ожидается: {known}"
        )

    explicit = payload.pop("event_type", event_type)
    if explicit != event_type:
        raise EventSchemaError(
            f"event_type={explicit!r} противоречит выбранному {event_type!r}"
        )

    payload["event_id"] = uuid4()
    payload["occurred_at"] = utc_now()
    payload["version"] = CURRENT_VERSION

    try:
        return model(**payload)
    except ValidationError as exc:
        raise EventSchemaError(
            f"Событие {event_type!r} не соответствует схеме: {exc}"
        ) from exc


def parse_event(topic: str, raw: bytes | str | dict[str, Any]) -> EventEnvelope:
    """Разбирает сообщение Kafka и проверяет конверт.

    Проверки по порядку:

    1. топик известен (DLQ-суффикс допускается);
    2. payload — JSON-объект;
    3. ``event_type`` совпадает с топиком;
    4. ``version`` равна :data:`CURRENT_VERSION`;
    5. payload валиден для модели события.

    Несовпадения логируются (``event.type_mismatch``,
    ``event.version_mismatch``, ``event.schema_mismatch``) и поднимаются
    как :class:`EventSchemaError`.

    :param topic: имя топика, из которого пришло сообщение.
    :param raw: ``bytes``/``str`` с JSON или уже разобранный dict.
    :raises EventSchemaError: любое несоответствие схеме.
    """
    expected_type = event_type_for_topic(topic)

    try:
        if isinstance(raw, dict):
            payload: Any = raw
        elif isinstance(raw, (bytes, bytearray, memoryview)):
            payload = json.loads(bytes(raw))
        else:
            payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EventSchemaError(f"Топик {topic}: некорректный JSON: {exc}") from exc

    if not isinstance(payload, dict):
        raise EventSchemaError(
            f"Топик {topic}: ожидался JSON-объект, получено {type(payload).__name__}"
        )

    event_type = payload.get("event_type")
    if event_type != expected_type:
        log.warning(
            "event.type_mismatch",
            topic=topic,
            event_type=event_type,
            expected=expected_type,
        )
        raise EventTypeMismatch(
            f"Топик {topic}: event_type={event_type!r}, ожидался {expected_type!r}"
        )

    version = payload.get("version")
    if version != CURRENT_VERSION:
        log.warning(
            "event.version_mismatch",
            topic=topic,
            event_type=event_type,
            version=version,
            expected=CURRENT_VERSION,
        )
        raise UnsupportedEventVersion(
            f"Топик {topic}: version={version!r}, поддерживается {CURRENT_VERSION}"
        )

    model = EVENT_MODELS[event_type]
    try:
        return model.model_validate(payload)
    except ValidationError as exc:
        log.warning("event.schema_mismatch", topic=topic, event_type=event_type)
        raise EventSchemaError(
            f"Топик {topic}: событие {event_type!r} не соответствует схеме: {exc}"
        ) from exc


def _event_type_of(model: type[EventEnvelope]) -> str:
    """Достаёт ``event_type`` из класса модели (у моделей есть default)."""
    field = model.model_fields.get("event_type")
    default = None if field is None else field.default
    if not isinstance(default, str):
        raise EventSchemaError(
            f"Модель {model.__name__} не задаёт event_type по умолчанию"
        )
    return default


__all__ = [
    "CURRENT_VERSION",
    "DLQ_SUFFIX",
    "EVENT_MODELS",
    "TOPIC_BATCH_PARSED",
    "TOPIC_BATCH_PARSED_DLQ",
    "TOPIC_BATCH_SYNCED",
    "TOPIC_FILE_UPLOADED",
    "TOPIC_FILE_UPLOADED_DLQ",
    "TOPIC_PRODUCT_FAILED",
    "BatchParsed",
    "BatchSynced",
    "EventEnvelope",
    "EventSchemaError",
    "EventType",
    "EventTypeMismatch",
    "FileUploaded",
    "ProductFailed",
    "UnsupportedEventVersion",
    "event_type_for_topic",
    "new_event",
    "parse_event",
    "utc_now",
]
