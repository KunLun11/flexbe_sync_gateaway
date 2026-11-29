"""XLSX feed parser: first sheet, first row is the header (SPEC §7.1)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

from openpyxl import load_workbook

from parser.formats.base import FormatError, RawRow

REQUIRED_COLUMNS = ("vendor_code", "name")


def _normalize_header(value: Any) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip().lower().replace(" ", "_")
    return normalized or None


def _is_empty_row(values: tuple[Any, ...]) -> bool:
    return all(value is None or (isinstance(value, str) and not value.strip()) for value in values)


def parse(source: str | Path) -> Iterator[RawRow]:
    """Stream rows from the first worksheet without loading the file in memory."""
    workbook = load_workbook(filename=source, read_only=True, data_only=True)
    try:
        if not workbook.worksheets:
            raise FormatError("В книге нет ни одного листа")
        sheet = workbook.worksheets[0]
        rows = sheet.iter_rows(values_only=True)

        header_row = next(rows, None)
        if header_row is None:
            raise FormatError("Пустой файл: нет строки заголовков")

        headers = [_normalize_header(cell) for cell in header_row]
        missing = [column for column in REQUIRED_COLUMNS if column not in headers]
        if missing:
            raise FormatError("В заголовке отсутствуют обязательные колонки: " + ", ".join(missing))

        for row_number, values in enumerate(rows, start=2):
            if _is_empty_row(values):
                continue
            data: dict[str, Any] = {}
            for header, value in zip(headers, values, strict=False):
                if header is not None:
                    data[header] = value
            yield RawRow(row_number=row_number, data=data)
    finally:
        workbook.close()
