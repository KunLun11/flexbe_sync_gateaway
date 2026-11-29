"""Streaming local file storage for uploaded feeds (SPEC §4.3, stage 2.3)."""

from __future__ import annotations

import re
import shutil
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

_SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")
CHUNK_SIZE = 1024 * 1024  # 1 MiB


class StorageError(RuntimeError):
    """Base class for storage failures."""


class PayloadTooLarge(StorageError):
    """Uploaded file exceeds the configured limit (HTTP 413)."""


class InvalidPath(StorageError):
    """Stored path tries to escape the uploads root."""


@dataclass(frozen=True, slots=True)
class StoredFile:
    relative_path: str
    absolute_path: Path
    size_bytes: int


def safe_filename(filename: str, *, fallback: str = "upload") -> str:
    """Reduce an arbitrary client filename to a safe basename."""
    basename = Path(filename or "").name
    cleaned = _SAFE_NAME.sub("-", basename).strip("-.")
    return (cleaned or fallback)[:120]


def _uploads_root(root: str | Path) -> Path:
    return Path(root).expanduser().resolve()


def save_uploaded(
    uploaded_file,
    batch_id: uuid.UUID,
    *,
    root: str | Path,
    max_bytes: int,
    now: datetime | None = None,
) -> StoredFile:
    """Copy an uploaded file in 1 MiB chunks to ``uploads/YYYY/MM/<id>-<name>``.

    Raises :class:`PayloadTooLarge` as soon as the limit is crossed and
    removes the partial file, so no oversized garbage is left on disk.
    """
    moment = now or datetime.now(UTC)
    name = safe_filename(getattr(uploaded_file, "name", "upload"))
    relative = f"uploads/{moment:%Y/%m}/{batch_id}-{name}"
    target = _uploads_root(root) / relative
    target.parent.mkdir(parents=True, exist_ok=True)

    size = 0
    try:
        with target.open("wb") as destination:
            while True:
                chunk = uploaded_file.read(CHUNK_SIZE)
                if not chunk:
                    break
                size += len(chunk)
                if size > max_bytes:
                    raise PayloadTooLarge(f"Файл больше лимита {max_bytes // (1024 * 1024)} MB")
                destination.write(chunk)
    except PayloadTooLarge:
        target.unlink(missing_ok=True)
        raise
    except Exception:
        target.unlink(missing_ok=True)
        raise

    return StoredFile(relative_path=relative, absolute_path=target, size_bytes=size)


def resolve(relative_path: str, *, root: str | Path) -> Path:
    """Map a stored relative path to an absolute path inside the root."""
    root_path = _uploads_root(root)
    candidate = (root_path / relative_path).resolve()
    if root_path != candidate and root_path not in candidate.parents:
        raise InvalidPath(f"Путь {relative_path!r} выходит за пределы {root_path}")
    return candidate


def delete(relative_path: str, *, root: str | Path) -> None:
    """Best-effort removal of a stored file."""
    try:
        resolve(relative_path, root=root).unlink(missing_ok=True)
    except (InvalidPath, OSError):
        return


def clear_root(root: str | Path) -> None:
    """Remove all uploads (used by tests and local reset scripts)."""
    shutil.rmtree(_uploads_root(root), ignore_errors=True)
