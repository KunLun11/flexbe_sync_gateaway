"""Alembic environment for the ``orchestrator`` schema.

Migrations use psycopg (sync); the worker runtime uses asyncpg.
"""

from __future__ import annotations

import sys
from pathlib import Path

from alembic import context
from sqlalchemy import pool, text
from sqlalchemy.engine import engine_from_config

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from orchestrator.config import OrchestratorSettings

config = context.config
settings = OrchestratorSettings()
_DSN = settings.postgres.dsn.replace("postgresql://", "postgresql+psycopg://", 1)
# configparser treats ``%`` as interpolation syntax; DSN passwords may contain it.
config.set_main_option("sqlalchemy.url", _DSN.replace("%", "%%"))

SCHEMA = "orchestrator"
target_metadata = None


def _include_object(obj, name, type_, reflected, compare_to):
    return not (type_ == "table" and getattr(obj, "schema", None) not in (None, SCHEMA))


def _run_migrations(connection) -> None:
    connection.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))
    connection.commit()
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        version_table_schema=SCHEMA,
        include_schemas=True,
        include_object=_include_object,
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        version_table_schema=SCHEMA,
        include_schemas=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    engine = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with engine.connect() as connection:
        _run_migrations(connection)
    engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
