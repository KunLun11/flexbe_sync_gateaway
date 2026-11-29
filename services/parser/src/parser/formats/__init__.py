"""Format factory: the format comes from the event, not the extension."""

from __future__ import annotations

from parser.formats import json as json_format
from parser.formats import xlsx as xlsx_format
from parser.formats.base import FeedParser, FormatError, RawRow

PARSERS: dict[str, FeedParser] = {
    "xlsx": xlsx_format.parse,
    "json": json_format.parse,
}


def get_parser(source_format: str) -> FeedParser:
    try:
        return PARSERS[source_format]
    except KeyError as exc:
        raise FormatError(f"Формат {source_format!r} не поддерживается") from exc


__all__ = ["PARSERS", "FeedParser", "FormatError", "RawRow", "get_parser"]
