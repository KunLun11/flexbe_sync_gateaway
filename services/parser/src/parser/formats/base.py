"""Protocol shared by feed formats (SPEC §7.1–§7.2)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol


class FormatError(Exception):
    """Feed cannot be read at all (wrong structure, missing header, bad JSON)."""


@dataclass(frozen=True, slots=True)
class RawRow:
    """One row as it appears in the file, before validation."""

    row_number: int
    data: Mapping[str, Any]


class FeedParser(Protocol):
    """Callable that streams :class:`RawRow` from a saved file."""

    def __call__(self, source: str | Path) -> Iterator[RawRow]: ...
