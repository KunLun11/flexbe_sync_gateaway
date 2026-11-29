"""Unfold admin for batches and staging products (SPEC §6.6)."""

from __future__ import annotations

import json

from django.contrib import admin, messages
from django.http import HttpRequest, HttpResponse, HttpResponseRedirect
from django.urls import reverse
from django.utils.html import format_html
from shared.kafka_schemas import BatchParsed, new_event
from shared.logging import get_logger

from ingestion.kafka import publish_event_blocking
from ingestion.models import (
    BatchStatus,
    ProductStatus,
    StagingProduct,
    UploadBatch,
)

log = get_logger(__name__)

STATUS_COLORS = {
    BatchStatus.UPLOADED: "#64748b",
    BatchStatus.PARSING: "#0ea5e9",
    BatchStatus.PARSED: "#6366f1",
    BatchStatus.PARSING_FAILED: "#dc2626",
    BatchStatus.SYNCING: "#f59e0b",
    BatchStatus.COMPLETED: "#16a34a",
    BatchStatus.FAILED: "#dc2626",
}

PRODUCT_COLORS = {
    ProductStatus.PENDING: "#64748b",
    ProductStatus.SYNCED: "#16a34a",
    ProductStatus.FAILED: "#f59e0b",
    ProductStatus.FAILED_PERMANENT: "#dc2626",
}


def _badge(label: str, color: str) -> str:
    return format_html(
        '<span style="display:inline-block;padding:2px 8px;border-radius:999px;'
        'color:#fff;font-size:11px;font-weight:600;background:{}">{}</span>',
        color,
        label,
    )


class StagingProductInline(admin.TabularInline):
    model = StagingProduct
    extra = 0
    can_delete = False
    max_num = 0
    fields = (
        "row_number",
        "vendor_code",
        "name",
        "price",
        "quantity",
        "category_name",
        "status",
        "attempt_count",
        "error_message",
    )
    readonly_fields = fields

    def has_add_permission(self, request: HttpRequest, obj=None) -> bool:
        return False

    def has_change_permission(self, request: HttpRequest, obj=None) -> bool:
        return False


@admin.register(UploadBatch)
class UploadBatchAdmin(admin.ModelAdmin):
    list_display = (
        "short_id",
        "site_id",
        "source_format",
        "status_badge",
        "total_rows",
        "valid_rows",
        "invalid_rows",
        "created_count",
        "updated_count",
        "failed_count",
        "created_at",
    )
    list_filter = ("status", "source_format")
    search_fields = ("=id", "original_filename", "site_id")
    date_hierarchy = "created_at"
    ordering = ("-created_at",)
    readonly_fields = (
        "id",
        "site_id",
        "source_format",
        "original_filename",
        "storage_path",
        "file_size_bytes",
        "status",
        "total_rows",
        "valid_rows",
        "invalid_rows",
        "created_count",
        "updated_count",
        "failed_count",
        "error_message",
        "created_at",
        "parsed_at",
        "completed_at",
    )
    actions = ("retry_failed_products", "download_source_file")
    inlines = (StagingProductInline,)

    @admin.display(description="Batch", ordering="id")
    def short_id(self, obj: UploadBatch) -> str:
        return str(obj.id)[:8]

    @admin.display(description="Status", ordering="status")
    def status_badge(self, obj: UploadBatch) -> str:
        return _badge(obj.status, STATUS_COLORS.get(obj.status, "#64748b"))

    def has_add_permission(self, request: HttpRequest) -> bool:
        return False

    @admin.action(description="Retry failed products")
    def retry_failed_products(self, request: HttpRequest, queryset) -> None:
        total = 0
        for batch in queryset:
            requeued = (
                StagingProduct.objects.filter(
                    batch=batch,
                    status__in=(
                        ProductStatus.FAILED,
                        ProductStatus.FAILED_PERMANENT,
                    ),
                )
                .exclude(error_message__startswith="invalid:")
                .update(
                    status=ProductStatus.PENDING,
                    attempt_count=0,
                    error_code=None,
                    error_message=None,
                )
            )
            if not requeued:
                continue
            event = new_event(
                BatchParsed,
                batch_id=batch.id,
                site_id=batch.site_id,
                total_rows=batch.total_rows or 0,
                valid_rows=batch.valid_rows or 0,
                invalid_rows=batch.invalid_rows or 0,
            )
            try:
                publish_event_blocking(event)
            except Exception as exc:  # noqa: BLE001
                log.error("admin.retry_publish_failed", batch_id=str(batch.id))
                self.message_user(
                    request,
                    f"{batch.id}: статусы сброшены, но событие не отправлено ({exc})",
                    level=messages.ERROR,
                )
                continue
            total += requeued

        self.message_user(
            request,
            f"Перезапущено товаров: {total}",
            level=messages.SUCCESS,
        )

    @admin.action(description="Download source file")
    def download_source_file(self, request: HttpRequest, queryset) -> HttpResponse | None:
        batches = list(queryset[:2])
        if len(batches) == 1:
            return HttpResponseRedirect(reverse("batch-file", args=[batches[0].id]))
        for batch in queryset[:20]:
            self.message_user(
                request,
                format_html(
                    '<a href="{}">{}</a>',
                    reverse("batch-file", args=[batch.id]),
                    batch.id,
                ),
            )
        return None


@admin.register(StagingProduct)
class StagingProductAdmin(admin.ModelAdmin):
    list_display = (
        "vendor_code",
        "batch_link",
        "row_number",
        "name",
        "price",
        "quantity",
        "category_name",
        "status_badge",
        "attempt_count",
        "updated_at",
    )
    list_filter = ("status", "batch__source_format", "batch__site_id")
    search_fields = ("vendor_code", "name", "=batch__id")
    list_select_related = ("batch",)
    ordering = ("-updated_at",)
    readonly_fields = (
        "batch",
        "row_number",
        "vendor_code",
        "name",
        "description",
        "price",
        "quantity",
        "category_name",
        "status",
        "flexbe_product_id",
        "attempt_count",
        "error_code",
        "error_message",
        "updated_at",
        "raw_data_preview",
    )

    def has_add_permission(self, request: HttpRequest) -> bool:
        return False

    @admin.display(description="Batch", ordering="batch_id")
    def batch_link(self, obj: StagingProduct) -> str:
        url = reverse("admin:ingestion_uploadbatch_change", args=[obj.batch_id])
        return format_html('<a href="{}">{}</a>', url, str(obj.batch_id)[:8])

    @admin.display(description="Status", ordering="status")
    def status_badge(self, obj: StagingProduct) -> str:
        return _badge(obj.status, PRODUCT_COLORS.get(obj.status, "#64748b"))

    @admin.display(description="raw_data")
    def raw_data_preview(self, obj: StagingProduct) -> str:
        payload = json.dumps(obj.raw_data, ensure_ascii=False, indent=2, default=str)
        return format_html(
            '<pre style="max-height:420px;overflow:auto;margin:0;white-space:pre-wrap">{}</pre>',
            payload,
        )
