"""Chunking helpers that preserve order (index ↔ staging_product_id)."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence


def chunked[T](items: Sequence[T], size: int) -> Iterator[list[T]]:
    if size <= 0:
        raise ValueError("size должен быть положительным")
    for start in range(0, len(items), size):
        yield list(items[start : start + size])


def chunks_from_iterable[T](items: Iterable[T], size: int) -> Iterator[list[T]]:
    buffer: list[T] = []
    for item in items:
        buffer.append(item)
        if len(buffer) >= size:
            yield buffer
            buffer = []
    if buffer:
        yield buffer
