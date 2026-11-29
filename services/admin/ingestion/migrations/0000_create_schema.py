"""Create the ``ingestion`` schema before any table exists.

``infra/postgres/init.sql`` also creates it for a fresh Docker volume; this
migration covers databases created manually and is a no-op on SQLite.
"""

from __future__ import annotations

from django.db import migrations


def create_schema(apps, schema_editor):
    if schema_editor.connection.vendor == "postgresql":
        schema_editor.execute("CREATE SCHEMA IF NOT EXISTS ingestion")


def drop_schema(apps, schema_editor):
    if schema_editor.connection.vendor == "postgresql":
        schema_editor.execute("DROP SCHEMA IF EXISTS ingestion CASCADE")


class Migration(migrations.Migration):
    initial = True

    dependencies: list[tuple[str, str]] = []

    operations = [
        migrations.RunPython(create_schema, drop_schema),
    ]
