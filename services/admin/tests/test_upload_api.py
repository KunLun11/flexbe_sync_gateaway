"""API tests for upload/batch endpoints (SQLite, publisher mocked)."""

from __future__ import annotations

import uuid

import pytest
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import AsyncClient
from ingestion.models import (
    BatchStatus,
    ProductStatus,
    SourceFormat,
    StagingProduct,
    UploadBatch,
)


class FakePublisher:
    def __init__(self) -> None:
        self.events: list[object] = []

    async def publish(self, event) -> None:
        self.events.append(event)


@pytest.fixture
def publisher(monkeypatch):
    fake = FakePublisher()
    monkeypatch.setattr("ingestion.views.get_publisher", lambda: fake)
    return fake


def upload_file(name: str = "products.xlsx", content: bytes = b"PK-dummy") -> SimpleUploadedFile:
    content_type = (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        if name.endswith(".xlsx")
        else "application/json"
    )
    return SimpleUploadedFile(name, content, content_type=content_type)


@pytest.mark.django_db(transaction=True)
async def test_upload_returns_202_and_publishes_event(publisher) -> None:
    client = AsyncClient()
    response = await client.post(
        "/api/uploads",
        {"site_id": "12345", "file": upload_file()},
    )

    assert response.status_code == 202
    payload = response.json()
    assert payload["status"] == BatchStatus.UPLOADED

    batch = await UploadBatch.objects.aget(id=uuid.UUID(payload["batch_id"]))
    assert batch.site_id == 12345
    assert batch.source_format == SourceFormat.XLSX
    assert batch.storage_path.endswith("products.xlsx")

    assert len(publisher.events) == 1
    event = publisher.events[0]
    assert event.event_type == "file.uploaded"
    assert event.batch_id == batch.id

    await batch.adelete()


@pytest.mark.django_db(transaction=True)
async def test_upload_validates_site_id_and_extension(publisher) -> None:
    client = AsyncClient()

    missing_site = await client.post("/api/uploads", {"file": upload_file()})
    assert missing_site.status_code == 400
    assert missing_site.json()["error"]["code"] == "missing_site_id"

    bad_extension = await client.post(
        "/api/uploads",
        {"site_id": "1", "file": upload_file("products.csv", b"a,b")},
    )
    assert bad_extension.status_code == 415
    assert publisher.events == []


@pytest.mark.django_db(transaction=True)
async def test_batch_detail_and_list_cursor(publisher) -> None:
    client = AsyncClient()
    ids = []
    for _ in range(3):
        response = await client.post("/api/uploads", {"site_id": "777", "file": upload_file()})
        ids.append(response.json()["batch_id"])

    detail = await client.get(f"/api/batches/{ids[0]}")
    assert detail.status_code == 200
    assert detail.json()["batch_id"] == ids[0]

    page = await client.get("/api/batches", {"site_id": "777", "limit": "2"})
    body = page.json()
    assert len(body["items"]) == 2
    assert body["next_cursor"]

    page2 = await client.get(
        "/api/batches",
        {"site_id": "777", "limit": "2", "cursor": body["next_cursor"]},
    )
    assert len(page2.json()["items"]) == 1

    not_found = await client.get(f"/api/batches/{uuid.uuid4()}")
    assert not_found.status_code == 404

    from ingestion.models import UploadBatch as Batch

    await Batch.objects.filter(site_id=777).adelete()


@pytest.mark.django_db(transaction=True)
async def test_retry_resets_failed_products(publisher) -> None:
    batch = await UploadBatch.objects.acreate(
        site_id=42,
        source_format=SourceFormat.JSON,
        original_filename="products.json",
        storage_path="uploads/2026/11/x.json",
        file_size_bytes=3,
        status=BatchStatus.COMPLETED,
        total_rows=2,
        valid_rows=2,
        invalid_rows=0,
    )
    await StagingProduct.objects.acreate(
        batch=batch,
        row_number=1,
        vendor_code="SKU-1",
        name="A",
        raw_data={},
        status=ProductStatus.FAILED_PERMANENT,
        attempt_count=3,
        error_message="flexbe: nope",
    )
    await StagingProduct.objects.acreate(
        batch=batch,
        row_number=2,
        vendor_code="SKU-2",
        name="B",
        raw_data={},
        status=ProductStatus.FAILED_PERMANENT,
        attempt_count=0,
        error_message="invalid: vendor_code обязателен",
    )

    client = AsyncClient()
    response = await client.post(f"/api/batches/{batch.id}/retry")
    assert response.status_code == 202
    assert response.json()["requeued"] == 1

    synced = await StagingProduct.objects.aget(batch=batch, vendor_code="SKU-1")
    assert synced.status == ProductStatus.PENDING
    assert synced.attempt_count == 0

    invalid = await StagingProduct.objects.aget(batch=batch, vendor_code="SKU-2")
    assert invalid.status == ProductStatus.FAILED_PERMANENT

    await batch.adelete()
