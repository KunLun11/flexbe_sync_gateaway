"""Единая настройка JSON-логирования для всех сервисов (SPEC §5.2, §8).

Что гарантирует модуль:

* каждая строка лога — валидный JSON (удобно для Loki/ELK и для grep);
* в каждой записи есть ключи ``service``, ``event_id``, ``batch_id``
  (значения ``null``, если контекст ещё не привязан);
* записи сторонних библиотек (uvicorn, django, asyncpg, kafka-python)
  проходят через тот же форматтер, поэтому вывод однородный;
* уровень берётся из аргумента ``level`` или из переменной ``LOG_LEVEL``.

Использование в сервисе — один раз при старте::

    from shared.logging import configure_logging, get_logger

    configure_logging(service=settings.service_name, level=settings.log_level)
    log = get_logger(__name__)

    # Привязка контекста на время обработки события:
    structlog.contextvars.bind_contextvars(
        event_id=str(event.event_id), batch_id=str(event.batch_id)
    )
    log.info("event.processed", rows=498)
"""

from __future__ import annotations

import logging
import os
import re
import sys
from typing import Any

import structlog
from structlog.typing import EventDict, WrappedLogger

# Поля, которые обязаны присутствовать в каждом JSON-логе.
REQUIRED_FIELDS: tuple[str, ...] = ("service", "event_id", "batch_id")

# Имя сервиса задаётся в configure_logging и добавляется во все записи.
_service_name: str | None = None

# Собственный handler, чтобы при повторной настройке не плодить дубликаты
# и не затирать чужие handlers (например, handler тестового caplog).
_owned_handler: logging.Handler | None = None

# На случай токена в query-параметре: httpx логирует полный URL.
_TOKEN_RE = re.compile(r"(token=)[^&\s\"]+", re.IGNORECASE)


def _add_required_fields(
    logger: WrappedLogger,
    method_name: str,
    event_dict: EventDict,
) -> EventDict:
    """Проставляет обязательные поля, если их не задали явно.

    ``setdefault`` позволяет переопределять значения через
    ``bind_contextvars`` или аргументы конкретного вызова.
    """
    event_dict.setdefault("service", _service_name)
    event_dict.setdefault("event_id", None)
    event_dict.setdefault("batch_id", None)
    return event_dict


def _redact_secrets(
    logger: WrappedLogger,
    method_name: str,
    event_dict: EventDict,
) -> EventDict:
    """Скрывает значения токенов в URL, попадающих в логи httpx/aiokafka."""
    event = event_dict.get("event")
    if isinstance(event, str):
        event_dict["event"] = _TOKEN_RE.sub(r"\1***", event)
    return event_dict


def _resolve_level(level: str | int | None) -> int:
    """Превращает ``"INFO"`` / ``20`` / ``None`` в число для logging."""
    if level is None:
        level = os.getenv("LOG_LEVEL", "INFO")
    if isinstance(level, int):
        return level

    name = level.upper()
    levels = logging.getLevelNamesMapping()
    if name not in levels:
        allowed = ", ".join(sorted(levels))
        raise ValueError(f"Неизвестный уровень логирования {level!r}; допустимо: {allowed}")
    return levels[name]


def configure_logging(service: str, level: str | int | None = None) -> None:
    """Настраивает structlog + stdlib logging на вывод JSON в stdout.

    Функция идемпотентна: повторный вызов переключает уровень/имя сервиса
    и заменяет только свой handler.
    """
    global _service_name, _owned_handler

    _service_name = service
    log_level = _resolve_level(level)

    # Процессоры, общие для «родных» structlog-событий и для записей
    # сторонних библиотек (в ProcessorFormatter они называются foreign).
    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        _add_required_fields,
        _redact_secrets,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True, key="timestamp"),
        structlog.processors.StackInfoRenderer(),
    ]

    structlog.configure(
        processors=[
            *shared_processors,
            # Отдаём событие в stdlib, чтобы его отформатировал ProcessorFormatter.
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.format_exc_info,
            # sort_keys делает вывод детерминированным — удобно для тестов.
            structlog.processors.JSONRenderer(sort_keys=True),
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    if _owned_handler is not None:
        root.removeHandler(_owned_handler)
    root.addHandler(handler)
    root.setLevel(log_level)
    _owned_handler = handler


def get_logger(name: str | None = None, **initial_values: Any) -> structlog.stdlib.BoundLogger:
    """Возвращает structlog-логгер; ``configure_logging`` должен быть вызван раньше."""
    return structlog.get_logger(name, **initial_values)
