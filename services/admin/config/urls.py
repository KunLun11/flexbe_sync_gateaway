"""URL configuration: Django admin + JSON ingestion API (SPEC §6)."""

from __future__ import annotations

from django.conf import settings
from django.conf.urls.static import static
from django.contrib import admin
from django.urls import path
from ingestion import views

urlpatterns = [
    path("admin/", admin.site.urls),
    path("healthz", views.health_view, name="health"),
    path("api/health", views.health_view, name="api-health"),
    path("api/uploads", views.upload_view, name="upload"),
    path("api/batches", views.batch_list_view, name="batch-list"),
    path(
        "api/batches/<uuid:batch_id>",
        views.batch_detail_view,
        name="batch-detail",
    ),
    path(
        "api/batches/<uuid:batch_id>/retry",
        views.batch_retry_view,
        name="batch-retry",
    ),
    path(
        "api/batches/<uuid:batch_id>/file",
        views.batch_file_view,
        name="batch-file",
    ),
    path(
        "api/analytics/summary",
        views.analytics_summary_view,
        name="analytics-summary",
    ),
]

if settings.DEBUG:
    urlpatterns += static(settings.MEDIA_URL, document_root=settings.MEDIA_ROOT)
