"""JSON ingestion API (SPEC §6).

Views are async where they touch Kafka (the producer lives on the ASGI event
loop). File writes are pushed to a worker thread; all database access uses
Django's async ORM.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import datetime as dt
import uuid
from pathlib import Path
from typing import Any

from django.conf import settings
from django.core.exceptions import RequestDataTooBig
from django.db import connection
from django.db.models import Q
from django.http import (
    FileResponse,
    HttpRequest,
    HttpResponse,
    JsonResponse,
)
from django.views.decorators.csrf import csrf_exempt
from shared.kafka_schemas import (
    BatchParsed,
    FileUploaded,
    new_event,
)
from shared.logging import get_logger

from ingestion import storage
from ingestion.kafka import KafkaUnavailable, get_publisher
from ingestion.models import (
    BatchStatus,
    ProductStatus,
    SourceFormat,
    StagingProduct,
    UploadBatch,
)

log = get_logger(__name__)

ALLOWED_MIME_TYPES = {
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/json",
    "application/octet-stream",
    "application/zip",
    "text/json",
    "text/plain",
    "",
}
EXTENSION_FORMATS = {
    ".xlsx": SourceFormat.XLSX,
    ".xlsm": SourceFormat.XLSX,
    ".json": SourceFormat.JSON,
}
MAX_LIST_LIMIT = 100
DEFAULT_LIST_LIMIT = 20


def json_error(status: int, code: str, message: str) -> JsonResponse:
    """Uniform error payload: ``{"error": {"code", "message"}}``."""
    return JsonResponse(
        {"error": {"code": code, "message": message}},
        status=status,
        json_dumps_params={"ensure_ascii": False},
    )


# --------------------------------------------------------------------------- #
# health
# --------------------------------------------------------------------------- #


def health_view(_request: HttpRequest) -> JsonResponse:
    return JsonResponse({"status": "ok", "service": "admin"})


# --------------------------------------------------------------------------- #
# serialization helpers
# --------------------------------------------------------------------------- #


def _iso(value: dt.datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.UTC)
    return value.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")


def batch_payload(batch: UploadBatch) -> dict[str, Any]:
    return {
        "batch_id": str(batch.id),
        "site_id": batch.site_id,
        "source_format": batch.source_format,
        "original_filename": batch.original_filename,
        "file_size_bytes": batch.file_size_bytes,
        "status": batch.status,
        "total_rows": batch.total_rows,
        "valid_rows": batch.valid_rows,
        "invalid_rows": batch.invalid_rows,
        "created_count": batch.created_count,
        "updated_count": batch.updated_count,
        "failed_count": batch.failed_count,
        "error_message": batch.error_message,
        "created_at": _iso(batch.created_at),
        "parsed_at": _iso(batch.parsed_at),
        "completed_at": _iso(batch.completed_at),
        "status_url": f"/api/batches/{batch.id}",
        "file_url": f"/api/batches/{batch.id}/file",
    }


def encode_cursor(batch: UploadBatch) -> str:
    raw = f"{_iso(batch.created_at)}|{batch.id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[dt.datetime, uuid.UUID]:
    padding = "=" * (-len(cursor) % 4)
    try:
        raw = base64.urlsafe_b64decode(cursor + padding).decode()
        timestamp, identifier = raw.split("|", 1)
        moment = dt.datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        return moment, uuid.UUID(identifier)
    except (ValueError, TypeError, binascii.Error) as exc:
        raise ValueError("Некорректный курсор") from exc


# --------------------------------------------------------------------------- #
# upload
# --------------------------------------------------------------------------- #


def _choose_format(declared: str | None, filename: str) -> tuple[str | None, str | None]:
    """Return ``(format, error_code)``; exactly one of them is set."""
    extension = Path(filename or "").suffix.lower()
    extension_format = EXTENSION_FORMATS.get(extension)

    if declared:
        candidate = declared.strip().lower()
        if candidate not in {SourceFormat.XLSX, SourceFormat.JSON}:
            return None, "invalid_source_format"
        if extension_format is not None and extension_format != candidate:
            return None, "format_mismatch"
        return candidate, None

    if extension_format is None:
        return None, "unsupported_media_type"
    return extension_format, None


@csrf_exempt
async def upload_view(request: HttpRequest) -> HttpResponse:
    if request.method != "POST":
        return json_error(405, "method_not_allowed", "Используйте POST")

    try:
        site_id_raw = request.POST.get("site_id")
        declared = request.POST.get("source_format")
        uploaded = request.FILES.get("file")
    except RequestDataTooBig:
        return json_error(
            413,
            "payload_too_large",
            f"Файл больше {settings.MAX_UPLOAD_SIZE_MB} MB",
        )
    except Exception as exc:  # noqa: BLE001 - malformed multipart
        log.warning("upload.body_rejected", error=str(exc))
        return json_error(400, "invalid_request", "Не удалось разобрать multipart")

    if not site_id_raw:
        return json_error(400, "missing_site_id", "Поле site_id обязательно")
    try:
        site_id = int(site_id_raw)
        if site_id <= 0:
            raise ValueError
    except (TypeError, ValueError):
        return json_error(400, "invalid_site_id", "site_id должен быть положительным")

    if uploaded is None:
        return json_error(400, "missing_file", "Поле file обязательно")

    source_format, format_error = _choose_format(declared, uploaded.name or "")
    if format_error == "unsupported_media_type":
        return json_error(
            415,
            "unsupported_media_type",
            "Поддерживаются только .xlsx и .json",
        )
    if format_error == "format_mismatch":
        return json_error(
            415,
            "format_mismatch",
            "source_format не совпадает с расширением файла",
        )
    if format_error is not None:
        return json_error(400, format_error, "Некорректный source_format")
    assert source_format is not None

    content_type = (uploaded.content_type or "").lower()
    if content_type not in ALLOWED_MIME_TYPES:
        return json_error(
            415,
            "unsupported_media_type",
            f"MIME-тип {content_type!r} не поддерживается",
        )

    max_bytes = settings.MAX_UPLOAD_SIZE_BYTES
    if uploaded.size is not None and uploaded.size > max_bytes:
        return json_error(
            413,
            "payload_too_large",
            f"Файл больше {settings.MAX_UPLOAD_SIZE_MB} MB",
        )

    batch_id = uuid.uuid4()
    try:
        stored = await asyncio.to_thread(
            storage.save_uploaded,
            uploaded,
            batch_id,
            root=settings.MEDIA_ROOT,
            max_bytes=max_bytes,
        )
    except storage.PayloadTooLarge:
        return json_error(
            413,
            "payload_too_large",
            f"Файл больше {settings.MAX_UPLOAD_SIZE_MB} MB",
        )
    except Exception as exc:  # noqa: BLE001
        log.error("upload.storage_failed", error=str(exc))
        return json_error(500, "storage_error", "Не удалось сохранить файл")

    try:
        batch = await UploadBatch.objects.acreate(
            id=batch_id,
            site_id=site_id,
            source_format=source_format,
            original_filename=Path(uploaded.name or "upload").name,
            storage_path=stored.relative_path,
            file_size_bytes=stored.size_bytes,
            status=BatchStatus.UPLOADED,
        )
    except Exception as exc:  # noqa: BLE001
        storage.delete(stored.relative_path, root=settings.MEDIA_ROOT)
        log.error("upload.db_failed", error=str(exc))
        return json_error(500, "database_error", "Не удалось создать батч")

    event = new_event(
        FileUploaded,
        batch_id=batch.id,
        site_id=batch.site_id,
        source_format=batch.source_format,
        storage_path=batch.storage_path,
    )
    try:
        await get_publisher().publish(event)
    except KafkaUnavailable as exc:
        await UploadBatch.objects.filter(id=batch.id).adelete()
        storage.delete(stored.relative_path, root=settings.MEDIA_ROOT)
        log.error("upload.kafka_failed", error=str(exc))
        return json_error(503, "kafka_unavailable", "Kafka недоступна, попробуйте позже")

    log.info(
        "upload.accepted",
        event_id=str(event.event_id),
        batch_id=str(batch.id),
        size_bytes=stored.size_bytes,
    )
    return JsonResponse(
        {
            "batch_id": str(batch.id),
            "status": batch.status,
            "status_url": f"/api/batches/{batch.id}",
        },
        status=202,
    )


# --------------------------------------------------------------------------- #
# batches
# --------------------------------------------------------------------------- #


async def batch_detail_view(request: HttpRequest, batch_id: uuid.UUID) -> HttpResponse:
    if request.method != "GET":
        return json_error(405, "method_not_allowed", "Используйте GET")
    batch = await UploadBatch.objects.filter(id=batch_id).afirst()
    if batch is None:
        return json_error(404, "batch_not_found", "Батч не найден")
    return JsonResponse(batch_payload(batch))


async def batch_list_view(request: HttpRequest) -> HttpResponse:
    if request.method != "GET":
        return json_error(405, "method_not_allowed", "Используйте GET")

    site_id_raw = request.GET.get("site_id")
    if not site_id_raw:
        return json_error(400, "missing_site_id", "Параметр site_id обязателен")
    try:
        site_id = int(site_id_raw)
    except ValueError:
        return json_error(400, "invalid_site_id", "site_id должен быть числом")

    try:
        limit = int(request.GET.get("limit", DEFAULT_LIST_LIMIT))
    except ValueError:
        return json_error(400, "invalid_limit", "limit должен быть числом")
    limit = max(1, min(limit, MAX_LIST_LIMIT))

    queryset = UploadBatch.objects.filter(site_id=site_id)
    cursor_raw = request.GET.get("cursor")
    if cursor_raw:
        try:
            moment, identifier = decode_cursor(cursor_raw)
        except ValueError as exc:
            return json_error(400, "invalid_cursor", str(exc))
        queryset = queryset.filter(
            Q(created_at__lt=moment) | Q(created_at=moment, id__lt=identifier)
        )

    rows = [batch async for batch in queryset.order_by("-created_at", "-id")[: limit + 1]]
    has_more = len(rows) > limit
    rows = rows[:limit]
    next_cursor = encode_cursor(rows[-1]) if has_more and rows else None
    return JsonResponse(
        {
            "items": [batch_payload(batch) for batch in rows],
            "next_cursor": next_cursor,
            "limit": limit,
        }
    )


@csrf_exempt
async def batch_retry_view(request: HttpRequest, batch_id: uuid.UUID) -> HttpResponse:
    if request.method != "POST":
        return json_error(405, "method_not_allowed", "Используйте POST")

    batch = await UploadBatch.objects.filter(id=batch_id).afirst()
    if batch is None:
        return json_error(404, "batch_not_found", "Батч не найден")
    if batch.status in (BatchStatus.UPLOADED, BatchStatus.PARSING):
        return json_error(
            409,
            "batch_not_ready",
            "Батч ещё не распарсен — повтор невозможен",
        )

    requeued = await (
        StagingProduct.objects.filter(
            batch_id=batch.id,
            status__in=(
                ProductStatus.FAILED,
                ProductStatus.FAILED_PERMANENT,
            ),
        )
        .exclude(error_message__startswith="invalid:")
        .aupdate(
            status=ProductStatus.PENDING,
            attempt_count=0,
            error_code=None,
            error_message=None,
        )
    )

    if requeued:
        event = new_event(
            BatchParsed,
            batch_id=batch.id,
            site_id=batch.site_id,
            total_rows=batch.total_rows or 0,
            valid_rows=batch.valid_rows or 0,
            invalid_rows=batch.invalid_rows or 0,
        )
        try:
            await get_publisher().publish(event)
        except KafkaUnavailable as exc:
            log.error("retry.kafka_failed", batch_id=str(batch.id), error=str(exc))
            return json_error(
                503,
                "kafka_unavailable",
                "Статусы сброшены, но событие не отправлено. Повторите позже",
            )

    log.info("batch.retried", batch_id=str(batch.id), requeued=requeued)
    return JsonResponse(
        {"batch_id": str(batch.id), "requeued": requeued},
        status=202,
    )


def batch_file_view(_request: HttpRequest, batch_id: uuid.UUID) -> HttpResponse:
    batch = UploadBatch.objects.filter(id=batch_id).first()
    if batch is None:
        return json_error(404, "batch_not_found", "Батч не найден")
    try:
        path = storage.resolve(batch.storage_path, root=settings.MEDIA_ROOT)
    except storage.InvalidPath:
        return json_error(404, "file_not_found", "Файл не найден")
    if not path.is_file():
        return json_error(404, "file_not_found", "Файл не найден")
    return FileResponse(
        path.open("rb"),
        as_attachment=True,
        filename=batch.original_filename,
    )


# --------------------------------------------------------------------------- #
# analytics
# --------------------------------------------------------------------------- #


def analytics_summary_view(request: HttpRequest) -> HttpResponse:
    if request.method != "GET":
        return json_error(405, "method_not_allowed", "Используйте GET")

    clauses: list[str] = []
    params: list[Any] = []
    site_id = request.GET.get("site_id")
    if site_id:
        try:
            clauses.append("site_id = %s")
            params.append(int(site_id))
        except ValueError:
            return json_error(400, "invalid_site_id", "site_id должен быть числом")

    date_from = request.GET.get("from")
    date_to = request.GET.get("to")
    if date_from:
        clauses.append("day >= %s")
        params.append(date_from)
    if date_to:
        clauses.append("day <= %s")
        params.append(date_to)

    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        "SELECT site_id, day, event_type, status, cnt, total_duration_ms, "
        "avg_duration_ms FROM analytics.sync_events_daily "
        f"{where} ORDER BY day DESC, event_type LIMIT 500"
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            columns = [column[0] for column in cursor.description or []]
            rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    except Exception as exc:  # noqa: BLE001 - view may not exist yet
        log.warning("analytics.summary_unavailable", error=str(exc))
        return json_error(
            501,
            "analytics_not_ready",
            "Схема analytics ещё не создана (этап 5)",
        )

    for row in rows:
        row["day"] = row["day"].isoformat() if row["day"] else None
    return JsonResponse({"items": rows, "count": len(rows)})
