"""Общие настройки сервисов Flexbe Product Sync Gateway (SPEC §11).

Здесь описаны только *модели* переменных окружения. Экземпляр настроек
создаёт конкретный сервис в своём ``config.py`` — например::

    from shared.config import BaseServiceSettings

    class ParserSettings(BaseServiceSettings):
        service_name: str = "parser"
        kafka_consumer_group: str = "parser-worker"

    settings = ParserSettings()

Порядок источников у pydantic-settings: аргументы конструктора →
переменные окружения → файл ``.env`` (если он есть в рабочем каталоге) →
значения по умолчанию. То есть переменные окружения всегда важнее ``.env``.
"""

from __future__ import annotations

from typing import Literal
from urllib.parse import quote_plus

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class PostgresSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="POSTGRES_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    host: str = "postgres"
    port: int = Field(default=5432, ge=1, le=65535)
    user: str = "flexbe"
    password: SecretStr = SecretStr("changeme")
    db: str = "flexbe"

    @property
    def dsn(self) -> str:
        """DSN для asyncpg/psycopg: ``postgresql://user:pass@host:port/db``"""
        password = quote_plus(self.password.get_secret_value())
        return f"postgresql://{self.user}:{password}@{self.host}:{self.port}/{self.db}"


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="KAFKA_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    bootstrap: str = "kafka:9092"
    auto_offset_reset: Literal["earliest", "latest"] = "earliest"
    # Инвариант проекта: offset коммитится вручную после коммита транзакции.
    enable_auto_commit: bool = False


class BaseServiceSettings(BaseSettings):
    """Минимум, общий для всех сервисов.

    Наследник в конкретном сервисе задаёт своё ``service_name``
    и, при необходимости, группу консьюмера::

        class AuditSettings(BaseServiceSettings):
            service_name: str = "audit"
            kafka_consumer_group: str = "audit-worker"
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Имя сервиса попадает во все JSON-логи (обязательное поле ``service``).
    service_name: str
    # Читается из LOG_LEVEL; регистр не важен (см. валидатор ниже).
    log_level: LogLevel = "INFO"

    # Вложенные настройки. default_factory гарантирует, что каждый
    # PostgresSettings/KafkaSettings сам прочитает свои переменные окружения.
    postgres: PostgresSettings = Field(default_factory=PostgresSettings)
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        """``LOG_LEVEL=info`` и ``LOG_LEVEL=INFO`` должны работать одинаково."""
        if isinstance(value, str):
            return value.upper()
        return value
