"""Unit tests for streaming file storage."""

from __future__ import annotations

import io
import uuid

import pytest
from ingestion.storage import (
    InvalidPath,
    PayloadTooLarge,
    resolve,
    safe_filename,
    save_uploaded,
)


class FakeUpload(io.BytesIO):
    def __init__(self, data: bytes, name: str = "products.xlsx") -> None:
        super().__init__(data)
        self.name = name


def test_safe_filename_strips_directories_and_unsafe_chars() -> None:
    assert safe_filename("../../etc/passwd") == "passwd"
    assert safe_filename("Мой файл (1).xlsx") == "1-.xlsx"
    assert safe_filename("") == "upload"


def test_save_uploaded_writes_relative_path(tmp_path) -> None:
    batch_id = uuid.uuid4()
    stored = save_uploaded(FakeUpload(b"hello world"), batch_id, root=tmp_path, max_bytes=1024)

    assert stored.size_bytes == 11
    assert stored.relative_path.startswith("uploads/")
    assert stored.relative_path.endswith(f"{batch_id}-products.xlsx")
    assert stored.absolute_path.read_bytes() == b"hello world"


def test_save_uploaded_rejects_oversized_file(tmp_path) -> None:
    with pytest.raises(PayloadTooLarge):
        save_uploaded(FakeUpload(b"x" * 2048), uuid.uuid4(), root=tmp_path, max_bytes=1024)

    leftovers = list(tmp_path.rglob("*.xlsx"))
    assert leftovers == []


def test_resolve_rejects_traversal(tmp_path) -> None:
    with pytest.raises(InvalidPath):
        resolve("../secrets.txt", root=tmp_path)


def test_resolve_accepts_nested_path(tmp_path) -> None:
    (tmp_path / "uploads/2026/11").mkdir(parents=True)
    target = tmp_path / "uploads/2026/11/file.json"
    target.write_text("[]", encoding="utf-8")

    assert resolve("uploads/2026/11/file.json", root=tmp_path) == target
