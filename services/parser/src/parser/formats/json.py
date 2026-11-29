"""JSON feed parser: streamed array of objects (SPEC §7.2)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import ijson

from parser.formats.base import FormatError, RawRow


def parse(source: str | Path) -> Iterator[RawRow]:
    """Stream the top-level array with ``ijson`` (constant memory)."""
    try:
        with open(source, "rb") as stream:
            for row_number, item in enumerate(ijson.items(stream, "item"), start=1):
                if not isinstance(item, dict):
                    raise FormatError(f"Элемент #{row_number} не является JSON-объектом")
                yield RawRow(row_number=row_number, data=item)
    except ijson.JSONError as exc:
        raise FormatError(f"Некорректный JSON: {exc}") from exc
