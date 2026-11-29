#!/usr/bin/env python
"""Django management entrypoint for the admin/ingestion service."""

from __future__ import annotations

import os
import sys


def main() -> None:
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
    try:
        from django.core.management import execute_from_command_line
    except ImportError as exc:  # pragma: no cover - defensive
        raise ImportError("Django не установлен. Выполните `uv sync --all-packages`.") from exc
    execute_from_command_line(sys.argv)


if __name__ == "__main__":
    main()
