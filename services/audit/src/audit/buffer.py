"""In-memory buffer with size/time flush triggers (SPEC §7.2)."""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class AuditRow:
    event_id: Any
    event_type: str
    batch_id: Any
    site_id: int
    vendor_code: str | None
    status: str | None
    error_code: str | None
    duration_ms: int | None
    created_at: Any


class AuditBuffer:
    def __init__(self, *, size: int, interval_seconds: float) -> None:
        if size <= 0:
            raise ValueError("size должен быть положительным")
        self._rows: deque[AuditRow] = deque()
        self._size = size
        self._interval = interval_seconds
        self._last_flush = time.monotonic()

    def add(self, row: AuditRow) -> bool:
        """Append a row; return ``True`` when the size threshold is reached."""
        self._rows.append(row)
        return len(self._rows) >= self._size

    def is_due(self, now: float | None = None) -> bool:
        moment = time.monotonic() if now is None else now
        return bool(self._rows) and (moment - self._last_flush >= self._interval)

    def drain(self) -> list[AuditRow]:
        rows = list(self._rows)
        self._rows.clear()
        self._last_flush = time.monotonic()
        return rows

    def extend(self, rows: list[AuditRow]) -> None:
        """Return rows to the buffer after a failed flush."""
        self._rows.extendleft(reversed(rows))

    @property
    def pending(self) -> int:
        return len(self._rows)

    def __len__(self) -> int:
        return len(self._rows)
